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

import static org.dcache.macaroons.ZookeeperRevocations.pathFromIid;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.time.Instant;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheEvent;
import org.dcache.macaroons.MacaroonRevocations.RevocationRecord;
import org.junit.Before;
import org.junit.Test;

public class ZookeeperRevocationsTest {

    private static final String IID = "abc+/def";
    private static final String OTHER_IID = "ghi+/jkl";

    private CuratorFramework client;
    private ZookeeperRevocations revocations;

    @Before
    public void setUp() {
        client = mock(CuratorFramework.class, RETURNS_DEEP_STUBS);
        revocations = new ZookeeperRevocations();
        revocations.setCuratorFramework(client);
        revocations.setMaxEntries(100);
        revocations.setMaxEntriesPerUser(10);
    }

    @Test
    public void shouldEncodeAndDecodeRecord() throws Exception {
        Instant expires = Instant.parse("2026-12-01T00:00:00Z");
        Instant revoked = Instant.parse("2026-11-25T12:00:00Z");
        RevocationRecord record = new RevocationRecord(IID, "iid:signature", 1000, "alice",
              expires, revoked);

        RevocationRecord decoded = RevocationRecord.decode(IID, record.encode());

        assertEquals(record, decoded);
    }

    @Test
    public void shouldReportRevokedMacaroon() throws Exception {
        givenRevoked(record(IID, "alice", future()));

        assertTrue(revocations.isRevoked(IID));
    }

    @Test
    public void shouldNotReportUnknownMacaroon() {
        assertFalse(revocations.isRevoked(OTHER_IID));
    }

    @Test
    public void shouldForgetRemovedMacaroon() throws Exception {
        givenRevoked(record(IID, "alice", future()));

        givenEvent(PathChildrenCacheEvent.Type.CHILD_REMOVED, IID, new byte[0]);

        assertFalse(revocations.isRevoked(IID));
    }

    @Test
    public void shouldAcceptRevokedMacaroon() throws Exception {
        revocations.revoke(record(IID, "alice", future()), false);

        assertTrue(revocations.isRevoked(IID));
    }

    @Test
    public void shouldAcceptRepeatedRevocation() throws Exception {
        RevocationRecord record = record(IID, "alice", future());

        revocations.revoke(record, false);
        revocations.revoke(record, false);

        assertTrue(revocations.isRevoked(IID));
    }

    @Test
    public void shouldRefuseWhenGlobalLimitReached() throws Exception {
        revocations.setMaxEntries(2);

        revocations.revoke(record(IID, "alice", future()), false);
        revocations.revoke(record(OTHER_IID, "bob", future()), false);

        try {
            revocations.revoke(record("third", "carol", future()), false);
            fail("Expected RevocationLimitException");
        } catch (RevocationLimitException e) {
            assertFalse("Expected global limit", e.isPerUserLimit());
        }
    }

    @Test
    public void shouldRefuseWhenPerUserLimitReached() throws Exception {
        revocations.setMaxEntriesPerUser(1);

        revocations.revoke(record(IID, "alice", future()), false);

        try {
            revocations.revoke(record(OTHER_IID, "alice", future()), false);
            fail("Expected RevocationLimitException");
        } catch (RevocationLimitException e) {
            assertTrue("Expected per-user limit", e.isPerUserLimit());
        }
    }

    @Test
    public void shouldNotLimitPerUserForAdmin() throws Exception {
        revocations.setMaxEntriesPerUser(1);

        revocations.revoke(record(IID, "alice", future()), true);
        revocations.revoke(record(OTHER_IID, "alice", future()), true);

        assertTrue(revocations.isRevoked(OTHER_IID));
    }

    @Test
    public void shouldRemoveExpiredEntries() throws Exception {
        Instant past = Instant.now().minusSeconds(7200);
        revocations.revoke(record(IID, "alice", past), false);

        revocations.removeExpired();

        verify(client.delete()).forPath(pathFromIid(IID));
    }

    @Test
    public void shouldKeepUnexpiredEntries() throws Exception {
        revocations.revoke(record(IID, "alice", future()), false);

        revocations.removeExpired();

        verify(client.delete(), never()).forPath(pathFromIid(IID));
    }

    @Test
    public void shouldKeepRecentlyExpiredEntries() throws Exception {
        revocations.revoke(record(IID, "alice", Instant.now().minusSeconds(60)), false);

        revocations.removeExpired();

        verify(client.delete(), never()).forPath(pathFromIid(IID));
    }

    @Test
    public void shouldKeepEntriesThatNeverExpire() throws Exception {
        revocations.revoke(record(IID, "alice", Instant.MAX), false);

        revocations.removeExpired();

        verify(client.delete(), never()).forPath(pathFromIid(IID));
    }

    @Test
    public void shouldListRevocations() throws Exception {
        givenRevoked(record(IID, "alice", future()));

        String listing = revocations.new ListCommand().call();

        assertTrue(listing.contains(IID));
        assertTrue(listing.contains("alice"));
    }

    private static Instant future() {
        return Instant.now().plusSeconds(3600);
    }

    private static RevocationRecord record(String iid, String username, Instant expires) {
        return new RevocationRecord(iid, iid + ":0000000000", 1000, username, expires,
              Instant.now());
    }

    private void givenRevoked(RevocationRecord record) throws Exception {
        givenEvent(PathChildrenCacheEvent.Type.CHILD_ADDED, record.iid(), record.encode());
    }

    private void givenEvent(PathChildrenCacheEvent.Type type, String iid, byte[] data)
          throws Exception {
        ChildData child = new ChildData(pathFromIid(iid), null, data);
        revocations.childEvent(client, new PathChildrenCacheEvent(type, child));
    }
}
