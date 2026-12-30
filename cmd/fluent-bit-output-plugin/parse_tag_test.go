// Copyright 2026 SPDX-FileCopyrightText: Contributors to the Gardener project
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"regexp"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gardener/logging/v1/pkg/config"
)

var _ = Describe("parseTag", func() {
	const tag = "kubernetes.var.log.containers.test-pod_default_nginx-1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef.log"

	re := regexp.MustCompile(config.DefaultKubernetesMetadataTagPrefix + config.DefaultKubernetesMetadataTagExpression)

	It("should not parse the tag when there is no regexp (fallback disabled)", func() {
		Expect(parseTag(tag, nil)).To(BeNil())
	})

	It("should parse the kubernetes metadata from the tag", func() {
		Expect(parseTag(tag, re)).To(Equal(map[string]any{
			"pod_name":       "test-pod",
			"namespace_name": "default",
			"container_name": "nginx",
			"container_id":   "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
		}))
	})

	It("should return nil for a tag which does not match", func() {
		Expect(parseTag("invalid-tag-format", re)).To(BeNil())
	})

	It("should return nil for an empty tag", func() {
		Expect(parseTag("", re)).To(BeNil())
	})
})
