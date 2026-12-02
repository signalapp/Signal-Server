/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package org.whispersystems.textsecuregcm.configuration.dynamic;

/// @param enabled whether clients may fetch the content proxy token key and request content proxy tokens
public record DynamicContentProxyTokensConfiguration(boolean enabled) {}
