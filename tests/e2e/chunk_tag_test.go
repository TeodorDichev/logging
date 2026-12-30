// Copyright 2025 SPDX-FileCopyrightText: Contributors to the Gardener project
// SPDX-License-Identifier: Apache-2.0

// This file covers the extraction of the kubernetes metadata from the chunk tag.
//
// Why it is needed:
// fluent-bit hands the tag of a chunk to FLBPluginFlushCtx, which parses it once per flush (OutputPlugin.ParseTag)
// and passes the result to every SendRecord call of that chunk.
//
// What the other tests do not cover:
//   - pkg/plugin unit tests call SendRecord(entry, ParseTag(tag)) themselves. They verify the plugin contract,
//     but not that FLBPluginFlushCtx really passes the tag of the chunk it received.
//   - tests/plugin integration tests call SendRecord directly with a nil tag and a record that already carries
//     the kubernetes metadata.
//   - the other e2e features use the tail input, whose Lua processor always adds the kubernetes metadata, and
//     an output with fallback_to_tag_when_metadata_is_missing disabled. The tag fallback is never reached.
//
// To reach it, the feature deploys its own fluent-bit. It contains a dummy input, which allows a chunk tag to be
// set by hand, and a single output with the fallback enabled. The records carry neither kubernetes metadata nor a tag,
// so the chunk tag is the only source the plugin can take the metadata from. If FLBPluginFlushCtx stopped passing the
// chunk tag on, the records would have no metadata and the logs would not show up under the expected shoot in victoriaLogs.
//
// A second dummy input has a chunk tag that can not be parsed and records that carry the tag themselves. It covers
// the fallback and it should be removed if the fallback is deprecated.

package e2e

import (
	"context"
	_ "embed"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

//go:embed config/fluent-bit-chunk-tag.yaml
var chunkTagFluentBitConfig string

const (
	chunkTagNamespace = "shoot--logging--dev-01"
	chunkTagContainer = "tag-from-chunk"

	recordTagNamespace = "shoot--logging--dev-03"
	recordTagContainer = "tag-from-record"

	chunkTagFluentBitName = "fluent-bit-chunk-tag"
)

func TestChunkTagMetadata(t *testing.T) {
	f := features.New("plugin/chunk-tag").
		WithLabel("type", "plugin").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			g := NewWithT(t)

			r := cfg.Client().Resources(namespace)
			g.Expect(r.Create(ctx, chunkTagConfigMap())).To(Succeed(), "failed to create the config map")
			g.Expect(r.Create(ctx, chunkTagDeployment())).To(Succeed(), "failed to create the deployment")
			g.Expect(waitForDeploymentReady(ctx, cfg, namespace, chunkTagFluentBitName)).To(Succeed(), "fluent-bit is not ready")

			return ctx
		}).
		Assess("metadata is taken from the chunk tag", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			g := NewWithT(t)

			g.Eventually(func(g Gomega) {
				count := countLogs(ctx, g, cfg, `_time:24h k8s.namespace.name:="`+chunkTagNamespace+`" k8s.container.name:="`+chunkTagContainer+`" | count()`)
				t.Logf("logs attributed to the chunk tag: %d", count)
				g.Expect(count).To(BeNumerically(">=", 1), "logs should be attributed to the metadata of the chunk tag")
			}).WithTimeout(3 * time.Minute).WithPolling(10 * time.Second).Should(Succeed())

			return ctx
		}).
		Assess("metadata is taken from the record tag when the chunk tag is invalid", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			g := NewWithT(t)

			g.Eventually(func(g Gomega) {
				// Remove this test if the fallback to the record tag is removed
				//
				// The chunk tag of this input ("kubernetes.invalid") does not match the tag expression, so the plugin
				// has to fall back to the tag stored in the record.
				count := countLogs(ctx, g, cfg, `_time:24h k8s.namespace.name:="`+recordTagNamespace+`" k8s.container.name:="`+recordTagContainer+`" | count()`)
				t.Logf("logs attributed to the record tag: %d", count)
				g.Expect(count).To(BeNumerically(">=", 1), "logs should be attributed to the metadata of the tag stored in the record")
			}).WithTimeout(3 * time.Minute).WithPolling(10 * time.Second).Should(Succeed())

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			r := cfg.Client().Resources(namespace)
			if err := r.Delete(ctx, chunkTagDeployment()); err != nil {
				t.Logf("failed to delete the deployment: %v", err)
			}
			if err := r.Delete(ctx, chunkTagConfigMap()); err != nil {
				t.Logf("failed to delete the config map: %v", err)
			}

			return ctx
		}).
		Feature()

	testenv.Test(t, f)
}

func chunkTagConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: chunkTagFluentBitName, Namespace: namespace},
		Data:       map[string]string{"fluent-bit.yaml": chunkTagFluentBitConfig},
	}
}

// chunkTagDeployment returns a single fluent-bit instance with the plugin under test.
// It uses the same images and service account as the shared fluent-bit daemon set,
// but reads its own configuration.
func chunkTagDeployment() *appsv1.Deployment {
	labels := map[string]string{"app": chunkTagFluentBitName}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: chunkTagFluentBitName, Namespace: namespace, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName: "fluent-bit",
					InitContainers: []corev1.Container{
						{
							Name:            "copy-plugin",
							Image:           fluentBitPluginImage,
							ImagePullPolicy: corev1.PullNever,
							Command:         []string{"cp", "/source/plugins/.", "/plugins/"},
							VolumeMounts:    []corev1.VolumeMount{{Name: "plugins", MountPath: "/plugins"}},
						},
					},
					Containers: []corev1.Container{
						{
							Name:            "fluent-bit",
							Image:           fluentBitImage,
							ImagePullPolicy: corev1.PullNever,
							Command: []string{
								"/fluent-bit/bin/fluent-bit-watcher",
								"-c", "/fluent-bit/config/fluent-bit.yaml",
								"-e", "/fluent-bit/plugins/output_plugin.so",
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "config", MountPath: "/fluent-bit/config"},
								{Name: "plugins", MountPath: "/fluent-bit/plugins"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "config",
							VolumeSource: corev1.VolumeSource{
								ConfigMap: &corev1.ConfigMapVolumeSource{
									LocalObjectReference: corev1.LocalObjectReference{Name: chunkTagFluentBitName},
								},
							},
						},
						{Name: "plugins", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
					},
				},
			},
		},
	}
}

// countLogs runs the given count() LogsQL query against victoria-logs and returns the count.
func countLogs(ctx context.Context, g Gomega, cfg *envconf.Config, query string) int {
	output, err := queryCurl(ctx, cfg, namespace, query)
	g.Expect(err).NotTo(HaveOccurred(), "failed to query victoria-logs")

	count, err := parseQueryResponse(output)
	g.Expect(err).NotTo(HaveOccurred(), "failed to parse query response")

	return count
}
