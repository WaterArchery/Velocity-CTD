/*
 * Copyright (C) 2018-2026 Velocity Contributors
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package com.velocitypowered.proxy.connection.util;

import com.velocitypowered.api.proxy.server.PingOptions;
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.config.VelocityConfiguration;
import com.velocitypowered.proxy.plugin.virtual.VelocityVirtualPlugin;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class BackendHealth {

  private static final PingOptions PING_OPTIONS = PingOptions.builder().timeout(Duration.ofSeconds(1)).build();
  private static final Set<String> DOWN_SERVERS = ConcurrentHashMap.newKeySet();
  private static final AtomicBoolean STARTED = new AtomicBoolean();

  private BackendHealth() {
  }

  static boolean isDown(VelocityServer server, String serverName) {
    if (STARTED.compareAndSet(false, true)) {
      server.getScheduler().buildTask(VelocityVirtualPlugin.INSTANCE, () -> pingAll(server))
          .repeat(3, TimeUnit.SECONDS)
          .schedule();
    }
    return DOWN_SERVERS.contains(serverName);
  }

  private static void pingAll(VelocityServer server) {
    VelocityConfiguration config = server.getConfiguration();
    Set<String> serverNames = new HashSet<>(config.getAttemptConnectionOrder());
    serverNames.addAll(config.getHubServers());
    config.getForcedHostEntries().values().forEach(entry -> serverNames.addAll(entry.getServers()));
    DOWN_SERVERS.retainAll(serverNames);

    for (String serverName : serverNames) {
      server.getServer(serverName).ifPresent(registered -> registered.ping(PING_OPTIONS)
          .whenComplete((ping, error) -> {
            if (error == null) {
              DOWN_SERVERS.remove(serverName);
            } else {
              DOWN_SERVERS.add(serverName);
            }
          }));
    }
  }
}
