package com.picsou.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.picsou.exception.SyncException;
import com.picsou.port.TradeRepublicPort.TrTokens;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.math.BigDecimal;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class TradeRepublicAdapterTest {

    private static final Duration RESPONSE_TIMEOUT = Duration.ofSeconds(2);

    private DisposableServer server;

    // --- quotedPrice: bonds quote in percent of nominal, everything else in currency ---

    /** Trimmed from a real compactPortfolioByType payload (Romania 1.75% 2030). */
    private static final String BOND_POSITION = """
        {"isin":"XS2364199757","averageBuyIn":"0.8301","netSize":"592.8","status":"ACTIVE",
         "instrumentType":"bond","name":"juil. 2030",
         "bondInfo":{"currency":"EUR","maturityDate":"2030-07-13","minNominalAmount":"1000"}}
        """;

    private static final String FUND_POSITION = """
        {"isin":"IE00B4K48X80","averageBuyIn":"88.6473","netSize":"12.634783","status":"ACTIVE",
         "instrumentType":"fund","name":"Core MSCI Europe EUR (Acc)","bondInfo":null}
        """;

    private JsonNode node(String json) {
        try {
            return new ObjectMapper().readTree(json);
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    @Test
    void quotedPrice_bondPercentageIsBroughtOntoTheAverageBuyInScale() {
        // TR quotes 90.67 (% of nominal) against an averageBuyIn of 0.8301 (fraction of it).
        // netSize is the nominal in EUR, so 592.8 * 0.9067 = 537.49 -- not 53,749.
        BigDecimal price = TradeRepublicAdapter.quotedPrice(node(BOND_POSITION), new BigDecimal("90.67"));

        assertThat(price).isEqualByComparingTo("0.9067");
        assertThat(price.multiply(new BigDecimal("592.8")))
            .isEqualByComparingTo("537.49176");
    }

    @Test
    void quotedPrice_nonBondIsLeftUntouched() {
        assertThat(TradeRepublicAdapter.quotedPrice(node(FUND_POSITION), new BigDecimal("92.51")))
            .isEqualByComparingTo("92.51");
    }

    @Test
    void quotedPrice_missingTickerPriceStaysNullSoCallersFallBackToAverageBuyIn() {
        assertThat(TradeRepublicAdapter.quotedPrice(node(BOND_POSITION), null)).isNull();
    }

    @Test
    void quotedPrice_positionWithoutAnInstrumentTypeIsTreatedAsQuotedInCurrency() {
        // Legacy compactPortfolio payloads carry no instrumentType at all.
        assertThat(TradeRepublicAdapter.quotedPrice(
                node("{\"isin\":\"FR0000053225\",\"netSize\":\"4.0\"}"), new BigDecimal("12.9")))
            .isEqualByComparingTo("12.9");
    }

    @Test
    void productionConstructorIsExplicitSpringInjectionPoint() throws NoSuchMethodException {
        assertThat(TradeRepublicAdapter.class
            .getConstructor(ObjectMapper.class, String.class)
            .isAnnotationPresent(Autowired.class))
            .isTrue();
    }

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.disposeNow();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403})
    void refreshSession_rejectedStatusMapsToSessionExpired(int status) {
        TradeRepublicAdapter adapter = adapterReturning(status, "{\"detail\":\"rejected\"}");

        Throwable thrown = catchThrowable(() -> adapter.refreshSession("refresh-token"));

        assertThat(thrown)
            .isInstanceOf(SyncException.class)
            .hasMessage("SESSION_EXPIRED");
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 500, 503})
    void refreshSession_transientStatusMapsToUnavailable(int status) {
        TradeRepublicAdapter adapter = adapterReturning(status, "{\"detail\":\"temporary\"}");

        Throwable thrown = catchThrowable(() -> adapter.refreshSession("refresh-token"));

        assertThat(thrown)
            .isInstanceOf(SyncException.class)
            .hasMessageContaining("unavailable");
        assertThat(thrown.getMessage()).isNotEqualTo("SESSION_EXPIRED");
    }

    @Test
    void refreshSession_timeoutMapsToUnavailable() {
        server = HttpServer.create()
            .host("127.0.0.1")
            .port(0)
            .handle((request, response) -> Mono.never())
            .bindNow();
        TradeRepublicAdapter adapter = adapterFor(server, Duration.ofMillis(25));

        Throwable thrown = catchThrowable(() -> adapter.refreshSession("refresh-token"));

        assertThat(thrown)
            .isInstanceOf(SyncException.class)
            .hasMessageContaining("unavailable");
        assertThat(thrown.getMessage()).isNotEqualTo("SESSION_EXPIRED");
    }

    @Test
    void refreshSession_emptySuccessBodyIsNotSessionExpired() {
        TradeRepublicAdapter adapter = adapterReturning(200, "");

        Throwable thrown = catchThrowable(() -> adapter.refreshSession("refresh-token"));

        assertThat(thrown)
            .isInstanceOf(SyncException.class)
            .hasMessageContaining("empty response");
        assertThat(thrown.getMessage()).isNotEqualTo("SESSION_EXPIRED");
    }

    @Test
    void refreshSession_missingSessionTokenIsNotSessionExpired() {
        TradeRepublicAdapter adapter = adapterReturning(200, "{\"refreshToken\":\"rotated\"}");

        Throwable thrown = catchThrowable(() -> adapter.refreshSession("refresh-token"));

        assertThat(thrown)
            .isInstanceOf(SyncException.class)
            .hasMessageContaining("empty response");
        assertThat(thrown.getMessage()).isNotEqualTo("SESSION_EXPIRED");
    }

    @Test
    void refreshSession_validResponseKeepsPreviousRefreshTokenWhenNotRotated() {
        TradeRepublicAdapter adapter = adapterReturning(200, "{\"sessionToken\":\"new-session\"}");

        TrTokens tokens = adapter.refreshSession("refresh-token");

        assertThat(tokens.sessionToken()).isEqualTo("new-session");
        assertThat(tokens.refreshToken()).isEqualTo("refresh-token");
    }

    @Test
    void refreshSession_validResponseUsesRotatedRefreshToken() {
        TradeRepublicAdapter adapter = adapterReturning(
            200,
            "{\"sessionToken\":\"new-session\",\"refreshToken\":\"rotated\"}"
        );

        TrTokens tokens = adapter.refreshSession("refresh-token");

        assertThat(tokens.sessionToken()).isEqualTo("new-session");
        assertThat(tokens.refreshToken()).isEqualTo("rotated");
    }

    private TradeRepublicAdapter adapterReturning(int status, String body) {
        server = HttpServer.create()
            .host("127.0.0.1")
            .port(0)
            .handle((request, response) -> response
                .status(status)
                .header("Content-Type", "application/json")
                .sendString(Mono.just(body)))
            .bindNow();
        return adapterFor(server, RESPONSE_TIMEOUT);
    }

    private static TradeRepublicAdapter adapterFor(DisposableServer server, Duration timeout) {
        return new TradeRepublicAdapter(
            new ObjectMapper(),
            "http://127.0.0.1:" + server.port(),
            timeout
        );
    }
}
