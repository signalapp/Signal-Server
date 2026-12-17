/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.jetty;

import org.eclipse.jetty.http.HttpException;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.HttpStatus;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.util.Callback;

/// Limits the size of HTTP request bodies, using either the request’s `Content-Length` header or bytes read.
///
/// Unlike [org.eclipse.jetty.server.handler.SizeLimitHandler], this works with Jersey’s `@ManagedAsync`.
public class RequestBodySizeLimitHandler extends Handler.Wrapper {

  private final long maxRequestBodySize;

  public RequestBodySizeLimitHandler(final long maxRequestBodySize) {
    this.maxRequestBodySize = maxRequestBodySize;
  }

  @Override
  public boolean handle(final Request request, final Response response, final Callback callback) throws Exception {
    final long contentLength = request.getHeaders().getLongField(HttpHeader.CONTENT_LENGTH);

    if (contentLength > maxRequestBodySize) {
      // Response.writeError seems like it should work for this, but it strangely doesn't write the status for HTTP PUT
      response.setStatus(HttpStatus.PAYLOAD_TOO_LARGE_413);
      response.write(true, null, callback);
      return true;
    }

    return super.handle(new SizeLimitedRequest(request), response, callback);
  }

  private class SizeLimitedRequest extends Request.Wrapper {

    private long bytesRead = 0;
    private Content.Chunk failure;

    SizeLimitedRequest(final Request wrapped) {
      super(wrapped);
    }

    @Override
    public Content.Chunk read() {
      if (failure != null) {
        return failure;
      }

      final Content.Chunk chunk = super.read();

      if (chunk == null || Content.Chunk.isFailure(chunk)) {
        return chunk;
      }

      bytesRead += chunk.remaining();

      if (bytesRead > maxRequestBodySize) {
        chunk.release();

        // Failing the chunk allows the reader to handle the error.
        // c.f. org.eclipse.jetty.server.handler.SizeLimitHandler, which fails the request, causing a race with
        // Jersey’s async handling.
        failure = Content.Chunk.from(new HttpException.RuntimeException(HttpStatus.PAYLOAD_TOO_LARGE_413,
            "Request body is too large: " + bytesRead + ">" + maxRequestBodySize), true);
        return failure;
      }

      return chunk;
    }
  }
}
