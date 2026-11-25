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

import com.google.common.io.ByteSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;

/**
 * The set of macaroons that have been revoked. Implementations must support checking whether a
 * macaroon is revoked without contacting any external service, as this check is made on every
 * request that presents a macaroon.
 */
public interface MacaroonRevocations {

    /**
     * Return whether macaroons with the supplied iid have been revoked.
     */
    boolean isRevoked(String iid);

    /**
     * Revoke the macaroon described by the supplied record. Revoking an already revoked macaroon
     * has no further effect.
     *
     * @param record the details of the macaroon to revoke.
     * @param ignorePerUserLimit whether the caller is exempt from the per-user limit.
     * @throws RevocationLimitException if the revocation would exceed a configured limit.
     */
    void revoke(RevocationRecord record, boolean ignorePerUserLimit)
          throws RevocationLimitException, Exception;

    /**
     * Remove those entries whose macaroon has expired. This may delete shared state, so is only
     * called by the instance that is responsible for maintenance.
     */
    void removeExpired();

    /**
     * A single revoked macaroon. The iid identifies the macaroon; the macaroon ID is recorded to
     * help an administrator understand what was revoked. The entry may be discarded once the
     * macaroon's expiry has passed.
     */
    record RevocationRecord(String iid, String id, long uid, String username, Instant expires,
          Instant revokedAt) {

        private static final String ID_KEY = "id:";
        private static final String UID_KEY = "uid:";
        private static final String USER_KEY = "user:";
        private static final String EXPIRES_KEY = "expires:";
        private static final String REVOKED_KEY = "revoked:";

        /**
         * Encode this record as the contents of a Zookeeper node.
         */
        public byte[] encode() {
            StringBuilder sb = new StringBuilder();
            sb.append(ID_KEY).append(id).append('\n');
            sb.append(UID_KEY).append(uid).append('\n');
            sb.append(USER_KEY).append(username).append('\n');
            sb.append(EXPIRES_KEY).append(expires).append('\n');
            sb.append(REVOKED_KEY).append(revokedAt).append('\n');
            return sb.toString().getBytes(StandardCharsets.UTF_8);
        }

        /**
         * Decode the contents of a Zookeeper node. The iid is not stored in the node's data, so
         * must be supplied by the caller.
         */
        public static RevocationRecord decode(String iid, byte[] data) throws IOException {
            String id = null;
            long uid = -1;
            String username = "";
            String expires = null;
            String revoked = null;

            for (String line : ByteSource.wrap(data).asCharSource(StandardCharsets.UTF_8)
                  .readLines()) {
                if (line.startsWith(ID_KEY)) {
                    id = line.substring(ID_KEY.length());
                } else if (line.startsWith(UID_KEY)) {
                    try {
                        uid = Long.parseLong(line.substring(UID_KEY.length()));
                    } catch (NumberFormatException e) {
                        throw new IOException("Bad uid: " + e.getMessage());
                    }
                } else if (line.startsWith(USER_KEY)) {
                    username = line.substring(USER_KEY.length());
                } else if (line.startsWith(EXPIRES_KEY)) {
                    expires = line.substring(EXPIRES_KEY.length());
                } else if (line.startsWith(REVOKED_KEY)) {
                    revoked = line.substring(REVOKED_KEY.length());
                }
            }

            if (id == null) {
                throw new IOException("Missing '" + ID_KEY + "' line");
            }
            if (expires == null) {
                throw new IOException("Missing '" + EXPIRES_KEY + "' line");
            }
            if (revoked == null) {
                throw new IOException("Missing '" + REVOKED_KEY + "' line");
            }

            try {
                return new RevocationRecord(iid, id, uid, username, Instant.parse(expires),
                      Instant.parse(revoked));
            } catch (DateTimeParseException e) {
                throw new IOException("Bad timestamp: " + e.getMessage());
            }
        }
    }
}
