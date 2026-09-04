/*
 * Copyright (C) 2026 Velocity-CTD Contributors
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

package com.velocityctd.proxy.redis.depot.player;

import com.velocityctd.proxy.redis.VelocityRedis;
import com.velocityctd.proxy.redis.data.VelocityKick;
import com.velocityctd.proxy.redis.depot.AbstractDepotService;
import com.velocitypowered.api.proxy.player.PlayerSettings;
import com.velocitypowered.api.scheduler.ScheduledTask;
import com.velocitypowered.proxy.VelocityServer;
import com.velocitypowered.proxy.connection.client.ConnectedPlayer;
import com.velocitypowered.proxy.plugin.virtual.VelocityVirtualPlugin;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import net.kyori.adventure.text.Component;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.Unmodifiable;

/**
 * Represents an extension of the {@link AbstractDepotService} for the player depot, including
 * functionality to track certain information about a single player, or multiple players.
 */
public final class PlayerDepotService extends AbstractDepotService<UUID, PlayerEntry> {

  private static final Logger LOGGER = LogManager.getLogger(PlayerDepotService.class);

  /**
   * How long a cached getAll() result is reused.
   */
  private static final long SNAPSHOT_TTL_NANOS = Duration.ofSeconds(1L).toNanos();

  /**
   * How long an entry lives in Redis without being refreshed. Entries of a live proxy are
   * refreshed every sync tick, so this only drops entries a crashed proxy left behind.
   */
  private static final Duration ENTRY_TTL = Duration.ofMinutes(5L);

  /**
   * The Redis manager used to coordinate multi-proxy player synchronization.
   */
  private final VelocityRedis redis;

  /**
   * The proxy server instance associated with this depot service.
   */
  private final VelocityServer server;

  /**
   * Scheduled task responsible for periodically updating the total count of players
   * present across all proxies.
   */
  private final ScheduledTask updateTotalPlayerCountTask;

  /**
   * Scheduled task responsible for synchronizing player entries between Redis and
   * the current proxy, ensuring consistency with online players.
   */
  private final ScheduledTask syncPlayerEntriesTask;

  /**
   * The unique IDs this proxy has written to the depot. Used to clean up our own entries
   * without reading the whole hash back from Redis.
   */
  private final Set<UUID> ownedEntries = ConcurrentHashMap.newKeySet();

  /**
   * The number of players currently recorded across all proxies.
   */
  private int totalPlayerCount = 0;

  /**
   * Whether Redis accepted HEXPIRE. Turned off on servers older than Redis 7.4.
   */
  private boolean fieldTtlSupported = true;

  /**
   * The last getAll() result, or null before the first read.
   */
  private volatile @Nullable Snapshot snapshot;

  /**
   * Constructs a new {@link PlayerDepotService}.
   *
   * @param redis the {@link VelocityRedis} instance
   */
  public PlayerDepotService(@NotNull VelocityRedis redis) {
    super(PlayerEntry.class, redis.getProvider());

    this.redis = redis;
    this.server = redis.getServer();

    // Adopt entries left behind by an earlier run of this proxy, the sync task then drops them.
    for (PlayerEntry playerEntry : this.depot.values()) {
      if (playerEntry.getProxyId().equalsIgnoreCase(redis.getProxyId())) {
        this.ownedEntries.add(playerEntry.getUniqueId());
      }
    }

    this.updateTotalPlayerCountTask = redis.getServer().getScheduler()
            .buildTask(VelocityVirtualPlugin.INSTANCE, this::updateTotalPlayerCount)
            .repeat(Duration.ofMillis(250L))
            .schedule();

    this.syncPlayerEntriesTask = redis.getServer().getScheduler()
            .buildTask(VelocityVirtualPlugin.INSTANCE, this::syncPlayerEntries)
            .repeat(Duration.ofSeconds(1L))
            .schedule();
  }

  @Override
  public void teardown() {
    for (ConnectedPlayer player : this.server.getOnlinePlayers()) {
      this.depot.remove(player.getUniqueId());
    }

    if (this.updateTotalPlayerCountTask != null) {
      this.updateTotalPlayerCountTask.cancel();
    }

    if (this.syncPlayerEntriesTask != null) {
      this.syncPlayerEntriesTask.cancel();
    }
  }

  /**
   * Called when a {@link ConnectedPlayer} connects to the proxy.
   *
   * @param player the player that connected
   * @return {@code true} if the player was successfully added to the depot, {@code false} otherwise
   */
  public boolean onPlayerConnect(ConnectedPlayer player) {
    if (this.redis.isShutdown()) {
      return false;
    }

    if (this.depot.contains(player.getUniqueId())) {
      if (this.server.getConfiguration().isKickExistingPlayers()) {
        Component component = Component.translatable("multiplayer.disconnect.duplicate_login");
        PlayerEntry existingEntry = this.depot.get(player.getUniqueId());
        // Only send a VelocityKick if the existing player is on a DIFFERENT proxy.
        // If they are on this proxy, registerConnection() already kicked them locally.
        if (existingEntry != null && !existingEntry.getProxyId().equalsIgnoreCase(this.redis.getProxyId())) {
          this.redis.publish(new VelocityKick(player.getUniqueId(), component, existingEntry.getProxyId()));
        }
      } else {
        Component component = Component.translatable("velocity.error.already-connected-proxy.remote");
        player.disconnect0(component, true);
        return false;
      }
    }

    this.upsertPlayerEntry(player);
    return true;
  }

  /**
   * Called when a {@link ConnectedPlayer} disconnects from the proxy.
   *
   * @param player the player that disconnected
   */
  public void onPlayerDisconnect(ConnectedPlayer player) {
    if (this.redis.isShutdown()) {
      return;
    }

    PlayerEntry existing = this.depot.get(player.getUniqueId());
    if (existing == null) {
      return;
    }

    if (!existing.getProxyId().equalsIgnoreCase(this.redis.getProxyId())) {
      return;
    }

    ConnectedPlayer currentPlayer = this.server.getPlayer(player.getUniqueId()).orElse(null);
    if (currentPlayer != null && currentPlayer != player) {
      return;
    }

    this.ownedEntries.remove(player.getUniqueId());
    this.depot.remove(player.getUniqueId());
  }

  /**
   * Called when a {@link ConnectedPlayer} switches servers.
   *
   * @param player the player that switched servers
   * @param serverName the name of the server that the player switched to
   */
  public void onPlayerSwitchServer(ConnectedPlayer player, String serverName) {
    PlayerEntry playerEntry = this.getPlayerEntry(player.getUniqueId());
    if (playerEntry == null) {
      return;
    }

    playerEntry.setServerName(serverName);
    playerEntry.upsert();
  }

  /**
   * Called when a {@link ConnectedPlayer} changes its {@link PlayerSettings}.
   *
   * @param player the player that got its settings changed
   * @param settings the new settings
   */
  public void onPlayerSettingsChange(ConnectedPlayer player, PlayerSettings settings) {
    PlayerEntry playerEntry = this.getPlayerEntry(player.getUniqueId());
    if (playerEntry == null) {
      return;
    }

    playerEntry.setClientListingAllowed(settings.isClientListingAllowed());
    playerEntry.upsert();
  }

  /**
   * Get the total player count across all proxies, currently present in the depot.
   *
   * @return the total player count
   */
  public int getTotalPlayerCount() {
    return this.totalPlayerCount;
  }

  /**
   * Cached for about a second so frequent callers don't pull the whole
   * player hash from Redis every time.
   */
  @Override
  public @NotNull @Unmodifiable List<PlayerEntry> getAll() {
    Snapshot current = this.snapshot;
    if (current == null || System.nanoTime() - current.fetchedAt() >= SNAPSHOT_TTL_NANOS) {
      current = new Snapshot(System.nanoTime(), super.getAll());
      this.snapshot = current;
    }

    return current.entries();
  }

  /**
   * Get a player entry by their unique ID.
   *
   * @param uniqueId the unique ID of the player
   * @return the player entry, or {@code null} if the player is not present in the depot
   */
  public @Nullable PlayerEntry getPlayerEntry(UUID uniqueId) {
    return this.depot.get(uniqueId);
  }

  /**
   * Get a player entry by their username.
   *
   * @param username the username of the player
   * @return the player entry, or {@code null} if the player is not present in the depot
   */
  public @Nullable PlayerEntry getPlayerEntry(String username) {
    for (PlayerEntry entry : this.getAll()) {
      if (entry.getUsername().equalsIgnoreCase(username)) {
        return entry;
      }
    }

    return null;
  }

  /**
   * Checks whether a player is online.
   *
   * @param uniqueId the unique ID of the player
   * @return {@code true} if the player is online, {@code false} otherwise
   */
  public boolean isPlayerOnline(UUID uniqueId) {
    return this.depot.contains(uniqueId);
  }

  /**
   * Checks whether a player is online.
   *
   * @param username the username of the player
   * @return {@code true} if the player is online, {@code false} otherwise
   */
  public boolean isPlayerOnline(String username) {
    for (PlayerEntry entry : this.getAll()) {
      if (entry.getUsername().equalsIgnoreCase(username)) {
        return true;
      }
    }

    return false;
  }

  /**
   * Retrieves a list of player entries associated with a specific server.
   *
   * @param serverName the name of the server whose player entries are to be retrieved; must not be null
   * @return an unmodifiable list of {@link PlayerEntry} objects representing the players currently on the specified server; never null
   */
  public @NotNull @Unmodifiable List<PlayerEntry> getPlayerEntriesInServer(@NotNull String serverName) {
    return List.copyOf(this.queryAll(playerEntry -> serverName.equalsIgnoreCase(playerEntry.getServerName())));
  }

  /**
   * Retrieves a list of player entries associated with a specific proxy.
   *
   * @param proxyId the identifier of the proxy whose player entries are to be retrieved;
   *                must not be null or empty
   * @return an unmodifiable list of {@link PlayerEntry} objects representing players
   *         currently associated with the specified proxy; never null
   */
  public @NotNull @Unmodifiable List<PlayerEntry> getPlayerEntriesOnProxy(String proxyId) {
    return List.copyOf(this.queryAll(playerEntry -> playerEntry.getProxyId().equalsIgnoreCase(proxyId)));
  }

  /**
   * Upserts a player's entry in the depot. If an entry for the given player already exists,
   * it is updated with the latest details. If it doesn't exist, a new entry is created.
   *
   * @param player the {@link ConnectedPlayer} object representing the player for whom the entry is to be upserted; must not be null
   */
  public void upsertPlayerEntry(@NotNull ConnectedPlayer player) {
    PlayerEntry playerEntry = new PlayerEntry(player, this.redis.getProxyId());
    playerEntry.setDepot(this.depot);

    this.ownedEntries.add(player.getUniqueId());
    this.depot.upsert(playerEntry);
  }

  /**
   * Updates the total player count by recalculating the number of entries in the depot.
   */
  private void updateTotalPlayerCount() {
    if (this.redis.isShutdown()) {
      return;
    }

    this.totalPlayerCount = this.depot.size();
  }

  /**
   * Synchronizes the player entries within the depot. This method ensures that the depot's
   * player entries are kept up to date and consistent with the current state of players on
   * the server.
   */
  private void syncPlayerEntries() {
    if (this.redis.isShutdown()) {
      return;
    }

    // One HKEYS instead of one HEXISTS per online player.
    Set<String> presentKeys = new HashSet<>(this.depot.keys());

    for (ConnectedPlayer player : this.server.getOnlinePlayers()) {
      if (!player.isFullyConnected()) {
        continue;
      }

      if (presentKeys.contains(player.getUniqueId().toString())) {
        continue;
      }

      this.upsertPlayerEntry(player);
    }

    // Only our own entries can go stale here, so there is no need to read the whole hash.
    for (UUID uniqueId : this.ownedEntries) {
      if (this.server.getPlayer(uniqueId).isPresent()) {
        continue;
      }

      // Another proxy may have taken the entry over in the meantime, only drop it if it is still ours.
      PlayerEntry playerEntry = this.depot.get(uniqueId);
      if (playerEntry != null && playerEntry.getProxyId().equalsIgnoreCase(this.redis.getProxyId())) {
        playerEntry.remove();
      }

      // Only forget the entry once Redis confirmed the delete, so a failed tick retries it.
      this.ownedEntries.remove(uniqueId);
    }

    this.refreshEntryTtl();
  }

  /**
   * Refreshes the time to live on this proxy's entries, so entries left behind by a crashed
   * proxy drop out on their own. Skipped when Redis is too old for HEXPIRE.
   */
  private void refreshEntryTtl() {
    if (!this.fieldTtlSupported) {
      return;
    }

    try {
      this.depot.expire(this.ownedEntries, ENTRY_TTL);
    } catch (RuntimeException e) {
      this.fieldTtlSupported = false;
      LOGGER.warn("Redis rejected HEXPIRE, player entries will not expire on their own. "
              + "Redis 7.4 or newer is required for this.", e);
    }
  }

  /**
   * A cached getAll() result.
   *
   * @param fetchedAt when the entries were read
   * @param entries the cached entries
   */
  private record Snapshot(long fetchedAt, @Unmodifiable List<PlayerEntry> entries) {}
}
