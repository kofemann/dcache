/* dCache - http://www.dcache.org/
 *
 * Copyright (C) 2026 Deutsches Elektronen-Synchrotron
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package org.dcache.macaroons;

import static org.dcache.macaroons.ZookeeperSecretHandler.ZK_MACAROONS;

import com.google.common.base.Throwables;
import com.google.common.io.BaseEncoding;
import dmg.cells.nucleus.CellCommandListener;
import dmg.cells.nucleus.CellLifeCycleAware;
import dmg.util.command.Argument;
import dmg.util.command.Command;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.PathChildrenCache;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheEvent;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheListener;
import org.apache.curator.utils.CloseableUtils;
import org.apache.curator.utils.ZKPaths;
import org.apache.zookeeper.KeeperException;
import org.dcache.cells.CuratorFrameworkAware;
import org.dcache.util.ColumnWriter;
import org.dcache.util.spring.Required;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A Zookeeper-backed list of revoked macaroons. The list of revoked macaroons is mirrored in
 * memory, so that checking whether a macaroon is revoked does not involve a call to Zookeeper.
 * All instances may revoke a macaroon; leader election is used to identify a single instance that
 * is responsible for removing entries once the corresponding macaroon has expired.
 */
public class ZookeeperRevocations implements MacaroonRevocations, PathChildrenCacheListener,
      CuratorFrameworkAware, CellLifeCycleAware, CellCommandListener {

    private static final Logger LOGGER = LoggerFactory.getLogger(ZookeeperRevocations.class);
    private static final String ZK_MACAROONS_REVOKED = ZKPaths.makePath(ZK_MACAROONS, "revoked");

    /*
     * An issuer ID is base64-encoded and so may contain '/', which cannot be used in a Zookeeper
     * node name.  The node name is therefore a reversible URL-safe base64 encoding of the iid.
     */
    private static final BaseEncoding NODE_NAME_ENCODING = BaseEncoding.base64Url().omitPadding();

    /* Doors' clocks may disagree, so keep entries a while after the macaroon expires. */
    private static final Duration REMOVAL_MARGIN = Duration.ofHours(1);

    private final Map<String, RevocationRecord> revoked = new HashMap<>();

    private PathChildrenCache cache;
    private CuratorFramework client;
    private long maxEntries;
    private long maxEntriesPerUser;

    @Override
    public void setCuratorFramework(CuratorFramework client) {
        this.client = client;
        cache = new PathChildrenCache(client, ZK_MACAROONS_REVOKED, true);
    }

    @Required
    public void setMaxEntries(long maxEntries) {
        this.maxEntries = maxEntries;
    }

    @Required
    public void setMaxEntriesPerUser(long maxEntriesPerUser) {
        this.maxEntriesPerUser = maxEntriesPerUser;
    }

    @Override
    public void afterStart() {
        try {
            try {
                client.create().creatingParentsIfNeeded().forPath(ZK_MACAROONS_REVOKED);
            } catch (KeeperException.NodeExistsException e) {
                LOGGER.debug("Revocation path already exists");
            }
            cache.getListenable().addListener(this);
            cache.start();
        } catch (Exception e) {
            Throwables.throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public void beforeStop() {
        CloseableUtils.closeQuietly(cache);
    }

    @Override
    public void childEvent(CuratorFramework client, PathChildrenCacheEvent event)
          throws IOException {
        LOGGER.debug("Received event {}", event);

        ChildData child = event.getData();

        switch (event.getType()) {
            case CHILD_REMOVED:
                String iid = iidFromNodeName(ZKPaths.getNodeFromPath(child.getPath()));
                synchronized (revoked) {
                    revoked.remove(iid);
                }
                break;

            case CHILD_UPDATED:
                LOGGER.error("Revocation unexpectedly updated: {}", event);
                break;

            case CHILD_ADDED:
                String addedIid = iidFromNodeName(ZKPaths.getNodeFromPath(child.getPath()));
                RevocationRecord record = RevocationRecord.decode(addedIid, child.getData());
                synchronized (revoked) {
                    revoked.put(addedIid, record);
                }
                break;
        }
    }

    @Override
    public boolean isRevoked(String iid) {
        synchronized (revoked) {
            return revoked.containsKey(iid);
        }
    }

    @Override
    public void revoke(RevocationRecord record, boolean ignorePerUserLimit)
          throws RevocationLimitException, Exception {
        synchronized (revoked) {
            if (revoked.size() >= maxEntries) {
                throw new RevocationLimitException(false,
                      "Too many revoked macaroons (" + maxEntries + ")");
            }
            if (!ignorePerUserLimit && countForUser(record.username()) >= maxEntriesPerUser) {
                throw new RevocationLimitException(true,
                      "Too many revoked macaroons for " + record.username() + " ("
                            + maxEntriesPerUser + ")");
            }
        }

        try {
            client.create().creatingParentsIfNeeded()
                  .forPath(pathFromIid(record.iid()), record.encode());
        } catch (KeeperException.NodeExistsException e) {
            LOGGER.debug("Macaroon {} is already revoked", record.iid());
        }

        synchronized (revoked) {
            revoked.put(record.iid(), record);
        }
    }

    /**
     * Remove a revocation, so that the macaroon may be used again.
     *
     * @return false if there was no such revocation.
     */
    public boolean unrevoke(String iid) throws Exception {
        boolean existed = true;
        try {
            client.delete().forPath(pathFromIid(iid));
        } catch (KeeperException.NoNodeException e) {
            existed = false;
        }

        synchronized (revoked) {
            revoked.remove(iid);
        }
        return existed;
    }

    /**
     * Remove those entries whose macaroon has expired. This is called periodically by the
     * instance that currently holds the leader latch.
     */
    public void removeExpired() {
        /* Not Instant#plus on the expiry, as that may be Instant.MAX. */
        Instant cutoff = Instant.now().minus(REMOVAL_MARGIN);

        List<RevocationRecord> expired;
        synchronized (revoked) {
            expired = revoked.values().stream()
                  .filter(r -> r.expires().isBefore(cutoff))
                  .collect(Collectors.toList());
        }

        if (!expired.isEmpty()) {
            LOGGER.debug("Removing {} expired revocation entries", expired.size());
        }

        expired.forEach(this::remove);
    }

    private long countForUser(String username) {
        return revoked.values().stream()
              .filter(r -> r.username().equals(username))
              .count();
    }

    private void remove(RevocationRecord record) {
        String path = pathFromIid(record.iid());
        try {
            client.delete().forPath(path);
        } catch (KeeperException.NoNodeException e) {
            LOGGER.debug("Revocation entry {} already removed", record.iid());
        } catch (Exception e) {
            Throwables.throwIfUnchecked(e);
            LOGGER.error("Failed to delete path {} from ZK: {}", path, e.getMessage());
        }
    }

    @Command(name = "macaroon revocation ls", hint = "list revoked macaroons",
          description = "List the revoked macaroons.")
    public class ListCommand implements Callable<String> {

        @Override
        public String call() {
            List<RevocationRecord> records;
            synchronized (revoked) {
                records = new ArrayList<>(revoked.values());
            }
            records.sort(Comparator.comparing(RevocationRecord::revokedAt));

            ColumnWriter table = new ColumnWriter()
                  .header("IID").left("iid").space()
                  .header("ID").left("id").space()
                  .header("USER").left("user").space()
                  .header("REVOKED").left("revoked").space()
                  .header("EXPIRES").left("expires");
            records.forEach(r -> table.row()
                  .value("iid", r.iid())
                  .value("id", r.id())
                  .value("user", r.username())
                  .value("revoked", r.revokedAt())
                  .value("expires", r.expires()));
            return table.toString();
        }
    }

    @Command(name = "macaroon revocation rm", hint = "allow a revoked macaroon again",
          description = "Remove a revocation, so that the macaroon may be used again.  This "
                + "applies to all doors.")
    public class RemoveCommand implements Callable<String> {

        @Argument(usage = "The iid, as shown by 'macaroon revocation ls'.")
        String iid;

        @Override
        public String call() throws Exception {
            return unrevoke(iid) ? "" : "No such revocation: " + iid;
        }
    }

    static String pathFromIid(String iid) {
        return ZKPaths.makePath(ZK_MACAROONS_REVOKED, nodeName(iid));
    }

    static String nodeName(String iid) {
        return NODE_NAME_ENCODING.encode(iid.getBytes(StandardCharsets.US_ASCII));
    }

    private static String iidFromNodeName(String node) throws IOException {
        try {
            return new String(NODE_NAME_ENCODING.decode(node), StandardCharsets.US_ASCII);
        } catch (IllegalArgumentException e) {
            throw new IOException("Bad revocation node name '" + node + "'", e);
        }
    }
}
