/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package org.whispersystems.textsecuregcm.mappers;

import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import org.eclipse.jetty.http.HttpException;

/// Maps Jetty HTTP exceptions emitted while Jersey reads the request body
///
/// @see org.whispersystems.textsecuregcm.jetty.RequestBodySizeLimitHandler
public class JettyHttpExceptionMapper implements ExceptionMapper<HttpException.RuntimeException> {

  @Override
  public Response toResponse(final HttpException.RuntimeException exception) {
    return Response.status(exception.getCode()).build();
  }
}
