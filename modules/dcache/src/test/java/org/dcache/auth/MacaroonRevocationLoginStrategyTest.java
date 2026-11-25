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
package org.dcache.auth;

import static org.junit.Assert.fail;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;

import com.github.nitram509.jmacaroons.MacaroonsBuilder;
import com.google.common.net.InetAddresses;
import diskCacheV111.util.CacheException;
import diskCacheV111.util.PermissionDeniedCacheException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.security.auth.Subject;
import org.apache.curator.framework.CuratorFramework;
import org.dcache.macaroons.IdentifiedSecret;
import org.dcache.macaroons.MacaroonContext;
import org.dcache.macaroons.MacaroonProcessor;
import org.dcache.macaroons.MacaroonRevocations.RevocationRecord;
import org.dcache.macaroons.SecretHandler;
import org.dcache.macaroons.ZookeeperRevocations;
import org.junit.Before;
import org.junit.Test;

public class MacaroonRevocationLoginStrategyTest {

    private ZookeeperRevocations revocations;
    private LoginStrategy strategy;
    private String macaroon;
    private String iid;

    @Before
    public void setUp() throws Exception {
        revocations = new ZookeeperRevocations();
        revocations.setCuratorFramework(mock(CuratorFramework.class, RETURNS_DEEP_STUBS));
        revocations.setMaxEntries(100);
        revocations.setMaxEntriesPerUser(10);

        MacaroonProcessor processor = new MacaroonProcessor();
        processor.setSecretHandler(new FakeSecretHandler());
        processor.setRevocations(revocations);

        strategy = new MacaroonRevocationLoginStrategy(
              new CachingLoginStrategy(new MacaroonLoginStrategy(processor), 10, 1,
                    TimeUnit.HOURS),
              revocations);

        MacaroonContext identity = new MacaroonContext();
        identity.setUid(1000);
        identity.setGids(new long[]{1000});
        identity.setUsername("alice");
        macaroon = processor.buildMacaroon(Instant.now().plusSeconds(3600), identity,
              Collections.emptyList()).getMacaroon();
        iid = processor.verifyMacaroon(macaroon).getIssueId();
    }

    @Test
    public void shouldRejectCachedMacaroonOnceRevoked() throws Exception {
        login(macaroon);

        revoke();

        assertDenied(macaroon);
    }

    @Test
    public void shouldAcceptMacaroonAgainOnceRevocationIsRemoved() throws Exception {
        login(macaroon);
        revoke();
        assertDenied(macaroon);

        revocations.unrevoke(iid);

        login(macaroon);
    }

    @Test
    public void shouldRejectMacaroonDerivedFromARevokedOne() throws Exception {
        revoke();

        String derived = MacaroonsBuilder.modify(MacaroonsBuilder.deserialize(macaroon))
              .add_first_party_caveat("activity:DOWNLOAD")
              .getMacaroon()
              .serialize();

        assertDenied(derived);
    }

    private void revoke() throws Exception {
        revocations.revoke(new RevocationRecord(iid, iid, 1000, "alice",
              Instant.now().plusSeconds(3600), Instant.now()), false);
    }

    private void login(String token) throws CacheException {
        Subject subject = new Subject();
        subject.getPrincipals().add(new Origin(InetAddresses.forString("192.0.2.1")));
        subject.getPrivateCredentials().add(new BearerTokenCredential(token));
        strategy.login(subject);
    }

    private void assertDenied(String token) throws CacheException {
        try {
            login(token);
            fail("Expected PermissionDeniedCacheException");
        } catch (PermissionDeniedCacheException e) {
            // expected
        }
    }

    private static class FakeSecretHandler implements SecretHandler {

        private final IdentifiedSecret secret = new IdentifiedSecret("secret-id",
              "tiramisu is better!".getBytes(StandardCharsets.UTF_8));

        @Override
        public IdentifiedSecret secretExpiringAfter(Instant earliestExpiry,
              Supplier<IdentifiedSecret> newSecret) {
            return secret;
        }

        @Override
        public byte[] findSecret(String identifier) {
            return secret.getSecret();
        }
    }
}
