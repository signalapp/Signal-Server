/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.configuration;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.net.URI;
import org.whispersystems.textsecuregcm.configuration.secrets.SecretString;

public record PrivacyPassIssuerConfiguration(@NotNull URI uri,
                                             @NotBlank String clientCertificate,
                                             @NotNull SecretString clientPrivateKey) {}
