/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.configuration;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.dropwizard.util.DataSize;
import jakarta.validation.constraints.NotNull;

/// @param maxRequestBodySize The maximum size of an HTTP request body
public record HttpConfiguration(
    @NotNull @JsonProperty DataSize maxRequestBodySize
) {
}
