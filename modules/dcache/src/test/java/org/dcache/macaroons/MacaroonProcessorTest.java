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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.nitram509.jmacaroons.MacaroonsBuilder;
import com.google.common.net.InetAddresses;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.function.Supplier;
import org.junit.Before;
import org.junit.Test;

public class MacaroonProcessorTest {

    private static final InetAddress CLIENT = InetAddresses.forString("192.0.2.1");

    private MacaroonProcessor processor;
    private MacaroonRevocations revocations;

    @Before
    public void setUp() {
        processor = new MacaroonProcessor();
        processor.setSecretHandler(new FakeSecretHandler());
        revocations = mock(MacaroonRevocations.class);
        processor.setRevocations(revocations);
    }

    @Test
    public void shouldRejectRevokedMacaroon() throws Exception {
        when(revocations.isRevoked(any())).thenReturn(true);
        MacaroonProcessor.MacaroonBuildResult result = buildMacaroon(Instant.now().plusSeconds(60));

        try {
            processor.expandMacaroon(result.getMacaroon(), CLIENT);
            fail("Expected InvalidMacaroonException");
        } catch (InvalidMacaroonException e) {
            // expected
        }
    }

    @Test
    public void shouldAcceptUnrevokedMacaroon() throws Exception {
        when(revocations.isRevoked(any())).thenReturn(false);
        MacaroonProcessor.MacaroonBuildResult result = buildMacaroon(Instant.now().plusSeconds(60));

        MacaroonContext context = processor.expandMacaroon(result.getMacaroon(), CLIENT);

        assertEquals(1000, context.getUid());
        assertEquals("alice", context.getUsername());
    }

    @Test
    public void shouldVerifyExpiredMacaroonForRevocation() throws Exception {
        MacaroonProcessor.MacaroonBuildResult result = buildMacaroon(Instant.now().minusSeconds(60));

        MacaroonContext context = processor.verifyMacaroon(result.getMacaroon());

        assertEquals(1000, context.getUid());
        assertEquals("alice", context.getUsername());
        assertEquals(result.getId(), context.getId());
    }

    @Test
    public void shouldRejectMacaroonWithUnknownSecret() throws Exception {
        MacaroonProcessor.MacaroonBuildResult result = buildMacaroon(Instant.now().plusSeconds(60));
        processor.setSecretHandler(new FakeSecretHandler() {
            @Override
            public byte[] findSecret(String identifier) {
                return null;
            }
        });

        try {
            processor.verifyMacaroon(result.getMacaroon());
            fail("Expected InvalidMacaroonException");
        } catch (InvalidMacaroonException e) {
            // expected
        }
    }

    @Test(expected = InvalidMacaroonException.class)
    public void shouldNotRevokeUsingAnAppendedIssueId() throws Exception {
        String token = withCaveat(buildMacaroon(Instant.now().plusSeconds(60)).getMacaroon(),
              "iid:victim");

        processor.verifyMacaroon(token);
    }

    @Test(expected = InvalidMacaroonException.class)
    public void shouldRejectRepeatedIdentityWhenRevoking() throws Exception {
        String token = withCaveat(buildMacaroon(Instant.now().plusSeconds(60)).getMacaroon(),
              "id:2000;2000;bob");

        processor.verifyMacaroon(token);
    }

    @Test
    public void shouldKeepIssuedExpiryWhenRevokingAShortenedCopy() throws Exception {
        Instant expiry = Instant.now().plusSeconds(3600);
        String token = withCaveat(buildMacaroon(expiry).getMacaroon(),
              "before:" + Instant.now().plusSeconds(1));

        MacaroonContext context = processor.verifyMacaroon(token);

        assertEquals(expiry, context.getExpiry().get());
    }

    private static String withCaveat(String macaroon, String caveat) {
        return MacaroonsBuilder.modify(MacaroonsBuilder.deserialize(macaroon))
              .add_first_party_caveat(caveat)
              .getMacaroon()
              .serialize();
    }

    private MacaroonProcessor.MacaroonBuildResult buildMacaroon(Instant expiry) throws Exception {
        MacaroonContext identity = new MacaroonContext();
        identity.setUid(1000);
        identity.setGids(new long[]{1000});
        identity.setUsername("alice");
        return processor.buildMacaroon(expiry, identity, Collections.emptyList());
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
            return secret.getIdentifier().equals(identifier) ? secret.getSecret() : null;
        }
    }
}
