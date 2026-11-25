package org.dcache.macaroons;

import static com.google.common.base.Preconditions.checkArgument;
import static org.dcache.macaroons.CaveatValues.asIdentityCaveatValue;

import com.github.nitram509.jmacaroons.CaveatPacket;
import com.github.nitram509.jmacaroons.Macaroon;
import com.github.nitram509.jmacaroons.MacaroonsBuilder;
import com.github.nitram509.jmacaroons.MacaroonsConstants;
import com.github.nitram509.jmacaroons.MacaroonsVerifier;
import com.github.nitram509.jmacaroons.NotDeSerializableException;
import com.google.common.base.Throwables;
import com.google.common.hash.Hashing;
import java.net.InetAddress;
import java.security.SecureRandom;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import org.dcache.util.Strings;
import org.dcache.util.spring.Required;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class that acts as a facade to the Macaroon library.
 */
public class MacaroonProcessor {

    private static final Logger LOGGER = LoggerFactory.getLogger(MacaroonProcessor.class);
    private static final int SECRET_ID_LENGTH = 8;
    // In Base64, every 3 bytes is represented as 4 characters.
    private static final int SECRET_ID_LENGTH_BYTES = SECRET_ID_LENGTH * 3 / 4;

    // 48 bit: collision p=0.01 after 2.4x10^6 values, p=0.5 after 2x10^7.
    private static final int ISSUE_ID_LENGTH_BYTES = 6;

    private final SecureRandom random = new SecureRandom();

    private SecretHandler _secretHandler;
    private MacaroonRevocations _revocations;

    class CaveatMacaroonsBuilder extends MacaroonsBuilder {

        CaveatMacaroonsBuilder(String location, byte[] secretKey, String identifier) {
            super(location, secretKey, identifier);
        }

        void addCaveat(CaveatType type, Object value) {
            addCaveat(new Caveat(type, String.valueOf(value)));
        }

        void addCaveat(Caveat caveat) {
            add_first_party_caveat(caveat.toString());
        }
    }

    public class MacaroonBuildResult {

        private final String macaroon;
        private final String id;

        public MacaroonBuildResult(Macaroon macaroon, String id) {
            this.macaroon = macaroon.serialize();
            this.id = id;
        }

        public String getMacaroon() {
            return macaroon;
        }

        public String getId() {
            return id;
        }
    }

    @Required
    public void setSecretHandler(SecretHandler supplier) {
        _secretHandler = supplier;
    }

    /**
     * Accept a list of revoked macaroons. This is optional: without it, no macaroon is considered
     * revoked.
     */
    public void setRevocations(MacaroonRevocations revocations) {
        _revocations = revocations;
    }

    private IdentifiedSecret newSecret() {
        byte[] secret = new byte[MacaroonsConstants.MACAROON_SUGGESTED_SECRET_LENGTH];
        random.nextBytes(secret);

        byte[] rawId = Arrays.copyOf(Hashing.sha256().hashBytes(secret).asBytes(),
              SECRET_ID_LENGTH_BYTES);
        String identifier = Base64.getMimeEncoder().withoutPadding().encodeToString(rawId);

        return new IdentifiedSecret(identifier, secret);
    }

    private String newIssueId() {
        byte[] raw = new byte[ISSUE_ID_LENGTH_BYTES];
        random.nextBytes(raw);
        return Base64.getMimeEncoder().withoutPadding().encodeToString(raw);
    }

    public MacaroonBuildResult buildMacaroon(Instant expiry, MacaroonContext identity,
          Collection<Caveat> userSuppliedCaveats)
          throws InvalidCaveatException, InternalErrorException {
        IdentifiedSecret secret;
        try {
            secret = _secretHandler.secretExpiringAfter(expiry, this::newSecret);
        } catch (Exception e) {
            Throwables.throwIfUnchecked(e);
            String msg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            throw new InternalErrorException(msg, e);
        }

        CaveatMacaroonsBuilder builder = new CaveatMacaroonsBuilder(identity.getPath().toString(),
              secret.getSecret(), secret.getIdentifier());

        String issueId = newIssueId();
        builder.addCaveat(CaveatType.ISSUE_ID, issueId);
        builder.addCaveat(CaveatType.IDENTITY, asIdentityCaveatValue(identity));
        builder.addCaveat(CaveatType.BEFORE, expiry);

        identity.getRoot().ifPresent(p -> builder.addCaveat(CaveatType.ROOT, p));
        identity.getHome().ifPresent(p -> builder.addCaveat(CaveatType.HOME, p));
        identity.getPath().ifPresent(p -> builder.addCaveat(CaveatType.PATH, p));
        identity.getMaxUpload().ifPresent(p -> builder.addCaveat(CaveatType.MAX_UPLOAD, p));

        identity.getAllowedActivities()
              .map(CaveatValues::asActivityCaveatValue)
              .ifPresent(a -> builder.addCaveat(CaveatType.ACTIVITY, a));

        userSuppliedCaveats.stream().forEach(builder::addCaveat);

        Macaroon macaroon = builder.getMacaroon();
        String id = MacaroonContext.buildId(macaroon.signature, issueId);
        return new MacaroonBuildResult(macaroon, id);
    }

    public MacaroonContext expandMacaroon(String serialisedMacaroon, InetAddress clientAddress)
          throws InvalidMacaroonException {
        LOGGER.trace("Received macaroon validate message");

        Macaroon macaroon = MacaroonsBuilder.deserialize(serialisedMacaroon);

        byte[] secret = _secretHandler.findSecret(macaroon.identifier);
        checkArgument(secret != null, "Unable to find secret for macaroon [%s]",
              MacaroonContext.buildId(macaroon.signature, "-"));

        MacaroonsVerifier verifier = new MacaroonsVerifier(macaroon);

        ClientIPCaveatVerifier clientIPVerifier = new ClientIPCaveatVerifier(clientAddress);
        verifier.satisfyGeneral(clientIPVerifier);

        ContextExtractingCaveatVerifier contextExtractor = new ContextExtractingCaveatVerifier();
        verifier.satisfyGeneral(contextExtractor);

        if (!verifier.isValid(secret)) {
            StringBuilder error = new StringBuilder("Invalid macaroon [")
                  .append(MacaroonContext.buildId(macaroon.signature, "-"))
                  .append(']');

            Strings.combine(clientIPVerifier.getError(), " and ", contextExtractor.getError())
                  .ifPresent(msg -> error.append(": ").append(msg));

            throw new InvalidMacaroonException(error.toString());
        }

        MacaroonContext context = contextExtractor.getContext();
        context.setSignature(macaroon.signature);

        if (_revocations != null && context.getIssueId() != null
              && _revocations.isRevoked(context.getIssueId())) {
            throw new InvalidMacaroonException("Revoked macaroon [" + context.getId() + "]");
        }

        return context;
    }

    /**
     * Verify that the supplied serialised macaroon was issued by dCache, without checking any of
     * the restrictions encoded in its caveats. This allows a macaroon to be revoked even if it has
     * expired or may only be used from a different client address.
     *
     * @return the identity and other details encoded in the macaroon's caveats.
     * @throws InvalidMacaroonException if the macaroon is not a valid dCache macaroon.
     */
    public MacaroonContext verifyMacaroon(String serialisedMacaroon)
          throws InvalidMacaroonException {
        Macaroon macaroon;
        try {
            macaroon = MacaroonsBuilder.deserialize(serialisedMacaroon);
        } catch (RuntimeException e) {
            throw new InvalidMacaroonException("Not a macaroon: " + e.getMessage());
        }

        byte[] secret = _secretHandler.findSecret(macaroon.identifier);
        if (secret == null) {
            throw new InvalidMacaroonException("Unknown secret for macaroon");
        }

        MacaroonsVerifier verifier = new MacaroonsVerifier(macaroon);
        verifier.satisfyGeneral(c -> true);
        if (!verifier.isValid(secret)) {
            throw new InvalidMacaroonException("Invalid macaroon signature");
        }

        return extractClaims(macaroon);
    }

    private MacaroonContext extractClaims(Macaroon macaroon) throws InvalidMacaroonException {
        MacaroonContext context = new MacaroonContext();
        boolean haveIdentity = false;
        boolean haveCaveats = false;

        for (CaveatPacket packet : macaroon.caveatPackets) {
            if (packet.getType() != CaveatPacket.Type.cid) {
                continue;
            }

            try {
                Caveat caveat = new Caveat(packet.getValueAsText());
                switch (caveat.getType()) {
                    case ISSUE_ID:
                        /* Anyone may append caveats, so only the one dCache issued counts. */
                        if (haveCaveats) {
                            throw new InvalidMacaroonException("iid is not the first caveat");
                        }
                        context.updateIssueId(caveat.getValue());
                        break;
                    case IDENTITY:
                        CaveatValues.parseIdentityCaveatValue(context, caveat.getValue());
                        haveIdentity = true;
                        break;
                    case BEFORE:
                        /* The first is from when dCache issued the macaroon.  Later ones only
                         * shorten the life of a derived macaroon, not of those sharing its iid.
                         */
                        if (context.getExpiry().isEmpty()) {
                            context.updateExpiry(Instant.parse(caveat.getValue()));
                        }
                        break;
                    default:
                        break;
                }
                haveCaveats = true;
            } catch (IllegalArgumentException e) {
                throw new InvalidMacaroonException("Bad caveat: " + e.getMessage());
            } catch (InvalidCaveatException | DateTimeParseException e) {
                // Ignore caveats that are not relevant or that cannot be parsed.
                LOGGER.debug("Ignoring caveat: {}", e.toString());
            }
        }

        if (!haveIdentity) {
            throw new InvalidMacaroonException("Missing identity caveat");
        }

        context.setSignature(macaroon.signature);
        return context;
    }

    /**
     * Provide the values of all iid caveats of a token, without verifying the token.  The result
     * must only be used to reject a token, never to accept one.
     *
     * @return the iid values, or an empty list if the token is not a macaroon.
     */
    public static List<String> unverifiedIssueIds(String token) {
        Macaroon macaroon;
        try {
            macaroon = MacaroonsBuilder.deserialize(token);
        } catch (RuntimeException e) {
            // jmacaroons tends to throw "random" RuntimeException exceptions on bad input
            return List.of();
        }

        List<String> ids = new ArrayList<>();
        for (CaveatPacket packet : macaroon.caveatPackets) {
            if (packet.getType() != CaveatPacket.Type.cid) {
                continue;
            }

            try {
                Caveat caveat = new Caveat(packet.getValueAsText());
                if (caveat.hasType(CaveatType.ISSUE_ID)) {
                    ids.add(caveat.getValue());
                }
            } catch (InvalidCaveatException e) {
                LOGGER.debug("Ignoring caveat: {}", e.toString());
            }
        }
        return ids;
    }

    /**
     * Return whether the supplied token is formatted as a Macaroon.  This does not check whether
     * the token is valid.
     */
    public boolean isMacaroon(String token) {
        try {
            MacaroonsBuilder.deserialize(token);
            return true;
        } catch (NegativeArraySizeException | ArrayIndexOutOfBoundsException | NotDeSerializableException e) {
            // FIXME: jmacaroons tends to throw "random" RuntimeException exceptions on bad input
            return false;
        }
    }
}
