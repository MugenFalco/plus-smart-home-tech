package ru.yandex.practicum.gateway.security;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.springframework.web.reactive.function.server.RequestPredicates.path;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@AutoConfigureWebTestClient
class GatewaySecurityConfigTest {

    private static final String ORDER_BODY = """
            {"customerEmail": "ivan@example.com", "items": [{"productId": 1, "quantity": 1}]}
            """;

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void catalogGet_isPublic() {
        webTestClient.get()
                .uri("/api/products")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void categoriesAndInventoryGet_arePublic() {
        webTestClient.get()
                .uri("/api/categories")
                .exchange()
                .expectStatus().isOk();

        webTestClient.get()
                .uri("/api/inventory/10")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void orderCreate_withoutCredentials_isUnauthorized() {
        webTestClient.post()
                .uri("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(ORDER_BODY)
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void orderCreate_withWrongPassword_isUnauthorized() {
        webTestClient.post()
                .uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "wrong"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(ORDER_BODY)
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void orderCreate_withUserCredentials_passesSecurity() {
        webTestClient.post()
                .uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(ORDER_BODY)
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void orderCreate_withPasswordStoredAsHash_passesSecurity() {
        webTestClient.post()
                .uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("maria", "maria"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(ORDER_BODY)
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void ownOrders_withUserCredentials_passSecurity() {
        webTestClient.get()
                .uri("/api/orders/by-email?email=ivan@example.com")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isOk();

        webTestClient.get()
                .uri("/api/orders/1")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void productWrite_withUserCredentials_isForbidden() {
        webTestClient.patch()
                .uri("/api/products/10")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"price\": 100}")
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void productWrite_withAdminCredentials_passesSecurity() {
        webTestClient.patch()
                .uri("/api/products/10")
                .header(HttpHeaders.AUTHORIZATION, basic("anna", "anna"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"price\": 100}")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void inventoryWrite_withUserCredentials_isForbidden() {
        webTestClient.post()
                .uri("/api/inventory")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"productId\": 10, \"quantity\": 5}")
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void allOrders_withUserCredentials_isForbidden() {
        webTestClient.get()
                .uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("ivan", "ivan"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void allOrders_withAdminCredentials_passesSecurity() {
        webTestClient.get()
                .uri("/api/orders")
                .header(HttpHeaders.AUTHORIZATION, basic("anna", "anna"))
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void unknownRoute_withAdminCredentials_isForbidden() {
        webTestClient.get()
                .uri("/api/unknown")
                .header(HttpHeaders.AUTHORIZATION, basic("anna", "anna"))
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void corsPreflight_isPublic() {
        // абсолютный адрес: CORS-обработке нужна схема запроса, чтобы сравнить его источник с Origin
        webTestClient.options()
                .uri("http://localhost:8080/api/orders")
                .header(HttpHeaders.ORIGIN, "http://localhost:8443")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "authorization, content-type")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "http://localhost:8443");
    }

    private String basic(String username, String password) {
        String value = username + ":" + password;
        return "Basic " + Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    @TestConfiguration
    static class TestBackendConfig {

        @Bean
        RouterFunction<ServerResponse> testBackendRoutes() {
            return route(path("/test-backend"), request -> ServerResponse.ok().build());
        }
    }
}