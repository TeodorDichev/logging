// Copyright 2025 SPDX-FileCopyrightText: Contributors to the Gardener project
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"C"
)

import (
	"errors"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unsafe"

	"github.com/fluent/fluent-bit-go/output"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/gardener/logging/v1/pkg/app"
	"github.com/gardener/logging/v1/pkg/config"
	"github.com/gardener/logging/v1/pkg/healthz"
	"github.com/gardener/logging/v1/pkg/log"
	"github.com/gardener/logging/v1/pkg/metrics"
	"github.com/gardener/logging/v1/pkg/plugin"
	"github.com/gardener/logging/v1/pkg/types"
)

// flbContext is the per output instance state kept in the fluent-bit plugin context.
type flbContext struct {
	// id identifies the plugin instance in the plugins registry
	id string
	// tagRe extracts the kubernetes metadata from the tag of a chunk. It is nil when the fallback to the tag is disabled.
	tagRe *regexp.Regexp
}

// TODO(iypetrov): Refactor later to avoid global state + mixed responability of the components
func init() {
	app.Init()
	go func() {
		http.Handle("/metrics", promhttp.HandlerFor(app.Inst().PrometheusRegistry, promhttp.HandlerOpts{}))
		http.Handle("/healthz", healthz.Handler("", ""))
		if err := http.ListenAndServe(":2021", nil); err != nil {
			app.Inst().Logger.Error(err, "Fluent-bit-gardener-output-plugin")
		}
	}()
}

// FLBPluginRegister registers the plugin with fluent-bit
//
//export FLBPluginRegister
func FLBPluginRegister(ctx unsafe.Pointer) int {
	return output.FLBPluginRegisterWithOptions(
		ctx,
		output.WithName("gardener"),
		output.WithDescription("Ship fluent-bit logs to an Output"),
		output.WithConfigMap(app.Inst().ConfigSchema),
	)
}

// FLBPluginInit is called for each plugin instance
// Since fluent-bit 3, the context is recreated upon hot-reload.
// Any plugin instances created before are not present in the new context, which may lead to memory leaks.
//
//export FLBPluginInit
func FLBPluginInit(ctx unsafe.Pointer) int {
	a := app.Inst()
	logger := a.Logger

	dumpSchema()

	// shall create only if not found in the context and in plugins slice
	if fc, ok := output.FLBPluginGetContext(ctx).(flbContext); ok && a.PluginsRegistry.Contains(fc.id) {
		logger.Info("[flb-go]", "outputPlugin already present")

		return output.FLB_OK
	}

	configurationMap := configToStringMap(ctx)
	cfg, err := config.ParseConfigFromStringMap(configurationMap)

	if err != nil {
		a.PluginMetrics.Errors.WithLabelValues(metrics.ErrorFLBPluginInit).Inc()
		logger.Info("[flb-go] failed to launch", "error", err)

		return output.FLB_ERROR
	}

	if cfg.PluginConfig.LogLevel != "info" {
		logger = log.New(cfg.PluginConfig.LogLevel)
	}

	dumpConfiguration(reflect.ValueOf(*cfg))

	if cfg.PluginConfig.Pprof {
		setPprofProfile()
	}

	id, _, _ := strings.Cut(string(uuid.NewUUID()), "-")

	outputPlugin, err := plugin.NewPlugin(cfg, log.New(cfg.PluginConfig.LogLevel), a.PluginMetrics, a.OTLPMetricsSetup)
	if err != nil {
		a.PluginMetrics.Errors.WithLabelValues(metrics.ErrorNewPlugin).Inc()
		logger.Error(err, "[flb-go] error creating output plugin", "id", id)

		return output.FLB_ERROR
	}

	// the regexp to parse the tag of a chunk with, only if the fallback to the tag is enabled
	var tagRe *regexp.Regexp
	if cfg.PluginConfig.KubernetesMetadata.FallbackToTagWhenMetadataIsMissing {
		tagRe = regexp.MustCompile(cfg.PluginConfig.KubernetesMetadata.TagPrefix + cfg.PluginConfig.KubernetesMetadata.TagExpression)
	}

	// register outputPlugin instance, to be retrievable when sending logs
	output.FLBPluginSetContext(ctx, flbContext{id: id, tagRe: tagRe})
	// remember outputPlugin instance, required to cleanly dispose when fluent-bit is shutting down
	a.PluginsRegistry.Set(id, outputPlugin)

	logger.Info("[flb-go] output plugin initialized", "id", id, "count", a.PluginsRegistry.Len())

	return output.FLB_OK
}

// FLBPluginFlushCtx is called when the plugin is invoked to flush data
//
//export FLBPluginFlushCtx
func FLBPluginFlushCtx(ctx, data unsafe.Pointer, length C.int, tag *C.char) int {
	a := app.Inst()
	logger := a.Logger

	fc, ok := output.FLBPluginGetContext(ctx).(flbContext)
	id := fc.id
	if !ok {
		logger.Info("output plugin id not found in context")

		return output.FLB_ERROR
	}
	outputPlugin, ok := a.PluginsRegistry.Get(id)
	if !ok {
		a.PluginMetrics.Errors.WithLabelValues(metrics.ErrorFLBPluginFlushCtx).Inc()
		logger.Error(errors.New("not found"), "outputPlugin not found in plugins map", "id", id)

		return output.FLB_ERROR
	}

	var ret int
	var ts any
	var record map[any]any

	tagMeta := parseTag(C.GoString(tag), fc.tagRe)
	dec := output.NewDecoder(data, int(length))

	for {
		ret, ts, record = output.GetRecord(dec)
		if ret != 0 {
			break
		}

		var timestamp time.Time
		switch t := ts.(type) {
		case output.FLBTime:
			timestamp = ts.(output.FLBTime).Time
		case uint64:
			timestamp = time.Unix(int64(t), 0)
		default:
			logger.Info(fmt.Sprintf("[flb-go] unknown timestamp type: %T", ts))
			timestamp = time.Now()
		}

		// TODO: it shall also handle logs groups when opentelemetry envelope is enabled
		// https://docs.fluentbit.io/manual/data-pipeline/processors/opentelemetry-envelope
		l := types.OutputEntry{
			Timestamp: timestamp,
			Record:    toOutputRecord(record),
		}
		if err := outputPlugin.SendRecord(l, tagMeta); err != nil {
			return output.FLB_RETRY
		}
	}

	// Return options:
	//
	// output.FLB_OK    = data have been processed.
	// output.FLB_ERROR = unrecoverable error, do not try this again.
	// output.FLB_RETRY = retry to flush later.
	return output.FLB_OK
}

// FLBPluginExitCtx is called on plugin shutdown
//
//export FLBPluginExitCtx
func FLBPluginExitCtx(ctx unsafe.Pointer) int {
	a := app.Inst()
	logger := a.Logger

	fc, ok := output.FLBPluginGetContext(ctx).(flbContext)
	id := fc.id
	if !ok {
		logger.Error(errors.New("not found"), "outputPlugin not found in context")

		return output.FLB_ERROR
	}
	outputPlugin, ok := a.PluginsRegistry.Get(id)
	if !ok {
		return output.FLB_ERROR
	}
	outputPlugin.Close()
	a.PluginsRegistry.Remove(id)

	logger.Info("[flb-go] output plugin removed", "id", id, "count", a.PluginsRegistry.Len())

	return output.FLB_OK
}

// FLBPluginExit is called on fluent-bit shutdown
//
//export FLBPluginExit
func FLBPluginExit() int {
	a := app.Inst()
	a.PluginsRegistry.CleanupAll()

	a.Logger.Info("[flb-go] output plugin exit", "count", a.PluginsRegistry.Len())

	return output.FLB_OK
}

// parseTag extracts the kubernetes metadata from the tag of a fluent-bit chunk with the given regular expression.
// It returns nil if re is nil (the fallback to the tag is disabled) or if the tag does not match. Errors are not
// reported here: SendRecord falls back to the per-record extraction, which reports them.
//
// The returned map is shared by all records of the chunk passed to SendRecord, so it, and the record's
// "kubernetes" entry it ends up in, must be treated as read-only by the whole pipeline.
func parseTag(tag string, re *regexp.Regexp) map[string]any {
	if re == nil {
		return nil
	}

	meta, err := plugin.ParseKubernetesMetadata(tag, re)
	if err != nil {
		return nil
	}

	return meta
}

func main() {}
