/*
 * dCache - http://www.dcache.org/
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
package org.dcache.webdav.macaroons;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dmg.cells.nucleus.CellAddressCore;
import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.StringReader;
import java.time.Duration;
import java.time.Instant;
import javax.security.auth.Subject;
import org.dcache.auth.MacaroonPrincipal;
import org.dcache.auth.RolePrincipal;
import org.dcache.auth.UidPrincipal;
import org.dcache.auth.UserNamePrincipal;
import org.dcache.macaroons.InvalidMacaroonException;
import org.dcache.macaroons.MacaroonContext;
import org.dcache.macaroons.MacaroonProcessor;
import org.dcache.macaroons.MacaroonRevocations;
import org.dcache.macaroons.MacaroonRevocations.RevocationRecord;
import org.dcache.macaroons.RevocationLimitException;
import org.junit.Before;
import org.junit.Test;

public class MacaroonHttpFilterTest {

    private static final String SIGNATURE = "0123456789abcdef";
    private static final String IID = "iid-value";
    private static final String MACAROON_ID = MacaroonContext.buildId(SIGNATURE, IID);
    private static final String SERIALISED_MACAROON = "MDAxY2xvY2F0aW9u...";

    private MacaroonHttpFilter filter;
    private MacaroonProcessor processor;
    private MacaroonRevocations revocations;
    private HttpServletRequest request;
    private HttpServletResponse response;
    private FilterChain chain;

    @Before
    public void setUp() {
        processor = mock(MacaroonProcessor.class);
        revocations = mock(MacaroonRevocations.class);

        filter = new MacaroonHttpFilter();
        filter.setCellAddress(new CellAddressCore("webdav", "test"));
        filter.setMacaroonProcessor(processor);
        filter.setMacaroonRevocations(revocations);
        filter.setMaximumLifetime(Duration.ofDays(7).toMillis());
        request = mock(HttpServletRequest.class);
        when(request.getRemoteAddr()).thenReturn("192.0.2.1");
        when(request.getServletPath()).thenReturn("/data/file");
        response = mock(HttpServletResponse.class);
        chain = mock(FilterChain.class);
    }

    @Test
    public void shouldPassOnOtherRequests() throws Exception {
        when(request.getMethod()).thenReturn("POST");
        when(request.getContentType()).thenReturn("application/octet-stream");

        filter.doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
    }

    @Test
    public void shouldRefuseMacaroonRequestOverPlainHttp() throws Exception {
        when(request.getMethod()).thenReturn("POST");
        when(request.getContentType()).thenReturn("application/macaroon-request");
        when(request.isSecure()).thenReturn(false);

        filter.doFilter(request, response, chain);

        verify(chain, never()).doFilter(any(), any());
        verify(response).sendError(HttpServletResponse.SC_BAD_REQUEST, "Not secure transport");
    }

    @Test
    public void shouldRefuseRevocationOverPlainHttp() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(request.isSecure()).thenReturn(false);

        doRevocation(user(1000, "alice"));

        verify(response).sendError(HttpServletResponse.SC_BAD_REQUEST, "Not secure transport");
    }

    @Test
    public void shouldRefuseMacaroonRequestAuthenticatedByMacaroon() throws Exception {
        when(request.getMethod()).thenReturn("POST");
        when(request.getContentType()).thenReturn("application/macaroon-request");
        when(request.isSecure()).thenReturn(true);
        Subject subject = user(1000, "alice");
        subject.getPrincipals().add(new MacaroonPrincipal(MACAROON_ID));

        doRevocation(subject);

        verify(response).sendError(eq(HttpServletResponse.SC_FORBIDDEN), anyString());
        verify(processor, never()).buildMacaroon(any(), any(), any());
    }

    @Test
    public void shouldRevokeOwnMacaroon() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(processor.verifyMacaroon(SERIALISED_MACAROON)).thenReturn(macaroonContext(1000));

        doRevocation(user(1000, "alice"));

        verify(revocations).revoke(any(RevocationRecord.class), eq(false));
        verify(request).setAttribute("org.dcache.macaroon-revocation", MACAROON_ID);
        verify(response).setStatus(HttpServletResponse.SC_NO_CONTENT);
    }

    @Test
    public void shouldRefuseRevokingAnotherUsersMacaroon() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(processor.verifyMacaroon(SERIALISED_MACAROON)).thenReturn(macaroonContext(1001));

        doRevocation(user(1000, "bob"));

        verify(revocations, never()).revoke(any(), anyBoolean());
        verify(response).sendError(eq(HttpServletResponse.SC_FORBIDDEN), anyString());
    }

    @Test
    public void shouldAllowAdminToRevokeAnotherUsersMacaroon() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(processor.verifyMacaroon(SERIALISED_MACAROON)).thenReturn(macaroonContext(1001));

        doRevocation(admin());

        verify(revocations).revoke(any(RevocationRecord.class), eq(true));
        verify(response).setStatus(HttpServletResponse.SC_NO_CONTENT);
    }

    @Test
    public void shouldAllowAdminToRevokeById() throws Exception {
        givenRevocationRequest("{\"id\": \"" + IID + "\"}");

        doRevocation(admin());

        verify(revocations).revoke(any(RevocationRecord.class), eq(true));
        verify(request).setAttribute("org.dcache.macaroon-revocation", IID);
        verify(response).setStatus(HttpServletResponse.SC_NO_CONTENT);
    }

    @Test
    public void shouldRefuseNonAdminRevokingById() throws Exception {
        givenRevocationRequest("{\"id\": \"" + IID + "\"}");

        doRevocation(user(1000, "alice"));

        verify(revocations, never()).revoke(any(), anyBoolean());
        verify(response).sendError(eq(HttpServletResponse.SC_FORBIDDEN), anyString());
    }

    @Test
    public void shouldRejectUnknownMacaroon() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(processor.verifyMacaroon(SERIALISED_MACAROON))
              .thenThrow(new InvalidMacaroonException("Invalid macaroon"));

        doRevocation(user(1000, "alice"));

        verify(revocations, never()).revoke(any(), anyBoolean());
        verify(response).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    public void shouldRejectMacaroonWithoutIid() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        MacaroonContext context = new MacaroonContext();
        context.setUid(1000);
        context.setGids(new long[]{1000});
        context.setUsername("alice");
        context.setSignature(SIGNATURE);
        when(processor.verifyMacaroon(SERIALISED_MACAROON)).thenReturn(context);

        doRevocation(user(1000, "alice"));

        verify(revocations, never()).revoke(any(), anyBoolean());
        verify(response).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    public void shouldTreatRepeatedRevocationAsSuccess() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(processor.verifyMacaroon(SERIALISED_MACAROON)).thenReturn(macaroonContext(1000));

        doRevocation(user(1000, "alice"));
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        doRevocation(user(1000, "alice"));

        verify(response, times(2)).setStatus(HttpServletResponse.SC_NO_CONTENT);
    }

    @Test
    public void shouldRejectUnauthenticatedRequest() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");

        doRevocation(new Subject());

        verify(response).sendError(eq(HttpServletResponse.SC_UNAUTHORIZED), anyString());
    }

    @Test
    public void shouldRejectBadJson() throws Exception {
        givenRevocationRequest("not-json");

        doRevocation(user(1000, "alice"));

        verify(response).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    public void shouldRejectRequestWithoutMacaroonOrId() throws Exception {
        givenRevocationRequest("{}");

        doRevocation(user(1000, "alice"));

        verify(response).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
    }

    @Test
    public void shouldReportPerUserLimit() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(processor.verifyMacaroon(SERIALISED_MACAROON)).thenReturn(macaroonContext(1000));
        doThrow(new RevocationLimitException(true, "Too many")).when(revocations)
              .revoke(any(), anyBoolean());

        doRevocation(user(1000, "alice"));

        verify(response).sendError(eq(429), anyString());
    }

    @Test
    public void shouldReportGlobalLimit() throws Exception {
        givenRevocationRequest("{\"macaroon\": \"" + SERIALISED_MACAROON + "\"}");
        when(processor.verifyMacaroon(SERIALISED_MACAROON)).thenReturn(macaroonContext(1000));
        doThrow(new RevocationLimitException(false, "Too many")).when(revocations)
              .revoke(any(), anyBoolean());

        doRevocation(user(1000, "alice"));

        verify(response).sendError(eq(HttpServletResponse.SC_SERVICE_UNAVAILABLE), anyString());
    }

    private void givenRevocationRequest(String body) throws Exception {
        when(request.getMethod()).thenReturn("POST");
        when(request.getContentType()).thenReturn("application/macaroon-revocation");
        when(request.isSecure()).thenReturn(true);
        when(request.getReader()).thenReturn(new BufferedReader(new StringReader(body)));
    }

    private void doRevocation(Subject subject) throws Exception {
        Subject.callAs(subject, () -> {
            filter.doFilter(request, response, chain);
            return null;
        });
    }

    private static Subject user(long uid, String username) {
        Subject subject = new Subject();
        subject.getPrincipals().add(new UidPrincipal(uid));
        subject.getPrincipals().add(new UserNamePrincipal(username));
        return subject;
    }

    private static Subject admin() {
        Subject subject = new Subject();
        subject.getPrincipals().add(new UidPrincipal(0));
        subject.getPrincipals().add(new UserNamePrincipal("admin"));
        subject.getPrincipals().add(new RolePrincipal("admin"));
        return subject;
    }

    private static MacaroonContext macaroonContext(long uid) {
        MacaroonContext context = new MacaroonContext();
        context.setUid(uid);
        context.setGids(new long[]{uid});
        context.setUsername("alice");
        context.updateIssueId(IID);
        context.setSignature(SIGNATURE);
        context.updateExpiry(Instant.now().plus(Duration.ofHours(1)));
        return context;
    }
}
