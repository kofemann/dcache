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

import diskCacheV111.util.CacheException;
import diskCacheV111.util.PermissionDeniedCacheException;
import java.security.Principal;
import java.util.Set;
import javax.security.auth.Subject;
import org.dcache.macaroons.MacaroonProcessor;
import org.dcache.macaroons.MacaroonRevocations;

/**
 * Rejects logins that present a revoked macaroon.  This must be placed in front of any login
 * cache: otherwise a macaroon would continue to work, after being revoked, until its cache entry
 * expires.
 * <p>
 * The macaroon is not verified here.  This is safe because this class can only reject a login; the
 * wrapped LoginStrategy remains responsible for accepting it.
 */
public class MacaroonRevocationLoginStrategy implements LoginStrategy {

    private final LoginStrategy inner;
    private final MacaroonRevocations revocations;

    public MacaroonRevocationLoginStrategy(LoginStrategy inner, MacaroonRevocations revocations) {
        this.inner = inner;
        this.revocations = revocations;
    }

    @Override
    public LoginReply login(Subject subject) throws CacheException {
        for (BearerTokenCredential credential : subject.getPrivateCredentials(
              BearerTokenCredential.class)) {
            if (MacaroonProcessor.unverifiedIssueIds(credential.getToken()).stream()
                  .anyMatch(revocations::isRevoked)) {
                throw new PermissionDeniedCacheException("macaroon has been revoked");
            }
        }
        return inner.login(subject);
    }

    @Override
    public Principal map(Principal principal) throws CacheException {
        return inner.map(principal);
    }

    @Override
    public Set<Principal> reverseMap(Principal principal) throws CacheException {
        return inner.reverseMap(principal);
    }
}
