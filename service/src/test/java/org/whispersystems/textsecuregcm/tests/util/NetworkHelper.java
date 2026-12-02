/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.tests.util;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;

public class NetworkHelper {

  /// @return a port number on which a local server can be started
  /// @throws UncheckedIOException if no ports are available
  public static int findAvailablePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

}
