package org.metadatacenter.cedar.worker;

import io.dropwizard.testing.DropwizardTestSupport;
import io.dropwizard.testing.ResourceHelpers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.metadatacenter.config.CedarConfig;
import org.metadatacenter.config.environment.CedarEnvironmentVariableProvider;
import org.metadatacenter.model.SystemComponent;
import org.metadatacenter.util.test.EmbeddedCedarMySql;
import org.metadatacenter.util.test.EmbeddedCedarNeo4j;
import org.metadatacenter.util.test.PermissionMatrix;
import org.metadatacenter.util.test.TestAuthUtil;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.metadatacenter.util.test.PermissionMatrix.Actor.ANONYMOUS;
import static org.metadatacenter.util.test.PermissionMatrix.Actor.OTHER_USER;
import static org.metadatacenter.util.test.PermissionMatrix.Actor.OWNER;

/**
 * The authorization gate on the worker server's administrative command, asserted as a table so it
 * cannot quietly lose its gate — the worker counterpart to the resource server's matrix.
 *
 * <p>The single admin command, {@code regenerate-inclusion-subgraph}, now authorizes through the shared
 * {@code AdminCommand} policy rather than an inline check. It must refuse an anonymous caller with 401
 * and an authenticated non-admin with 403. Its permission, {@code INCLUSION_SUBGRAPH_RECREATE}, is
 * granted only by the {@code SEARCH_REINDEXER} role, which the seeded test users do not hold, so both
 * are genuinely unprivileged. ADMIN is deliberately never probed: it would pass the gate, and the point
 * is to assert the gate without ever running the subgraph regeneration.
 *
 * <p>The worker resolves the admin user and opens graph sessions at startup, so — like the worker smoke
 * test — an in-process MariaDB (log store) and Neo4j are seeded before the test support boots. The
 * seeded graph also resolves the two test users at request time, which is what makes the 403 assertions
 * meaningful. Ports are OS-assigned so the test never collides with a running dev worker.
 */
@Tag("integration")
public class AdminCommandAuthorizationMatrixTest {

  static {
    EmbeddedCedarMySql.startAndRedirectEnvironment("CEDAR_LOG_MYSQL", Map.of(
        "CEDAR_WORKER_HTTP_PORT", "0",
        "CEDAR_WORKER_ADMIN_PORT", "0",
        "CEDAR_REDIS_PERSISTENT_PORT", "1"));
    EmbeddedCedarNeo4j.startRedirectAndSeed(SystemComponent.SERVER_WORKER);
  }

  public static final DropwizardTestSupport<WorkerServerConfiguration> SERVER =
      new DropwizardTestSupport<>(WorkerServerApplication.class, ResourceHelpers.resourceFilePath("test-config.yml"));

  private static Map<PermissionMatrix.Actor, String> actors;
  private static String adminAuthHeader;

  @BeforeAll
  public static void oneTimeSetUp() throws Exception {
    SERVER.before();
    CedarConfig cedarConfig = CedarConfig.getInstance(CedarEnvironmentVariableProvider.getFor(SystemComponent.SERVER_WORKER));
    // OWNER and OTHER_USER are simply the two seeded non-admin users; there is no resource owner for an
    // admin command. Both must be refused. ANONYMOUS carries no Authorization header by contract.
    actors = Map.of(
        OWNER, TestAuthUtil.getTestUser1AuthHeader(cedarConfig),
        OTHER_USER, TestAuthUtil.getTestUser2AuthHeader(cedarConfig));
    adminAuthHeader = TestAuthUtil.getAdminUserAuthHeader(cedarConfig);
  }

  @AfterAll
  public static void oneTimeTearDown() {
    SERVER.after();
  }

  /** Reading a job runs nothing, so an administrator may be probed here. No job answers to this one. */
  @Test
  public void jobListingUsesTheStandardPagingEnvelopeAndValidatesItsFilters() throws Exception {
    for (String query : java.util.List.of("limit=1", "kind=inclusion-subgraph&offset=2147483647",
        "kind=unknown", "limit=501", "offset=-1", "page=2")) {
      HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder()
          .uri(URI.create("http://localhost:" + SERVER.getLocalPort() + "/jobs?" + query))
          .header("Authorization", adminAuthHeader).GET().build(), HttpResponse.BodyHandlers.ofString());
      boolean valid = query.startsWith("limit=1") || query.startsWith("kind=inclusion-subgraph");
      assertEquals(valid ? 200 : 400, response.statusCode(), response.body());
      if (valid) {
        var body = org.metadatacenter.util.json.JsonMapper.STRICT_MAPPER.readTree(response.body());
        assertEquals(0, body.path("jobs").size());
        assertEquals(0, body.path("totalCount").asInt());
        org.junit.jupiter.api.Assertions.assertTrue(body.has("request") && body.has("paging"), response.body());
      }
    }
  }

  @Test
  public void anAdministratorIsToldNoJobAnswersToAnUnknownIdentifier() throws Exception {
    HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + SERVER.getLocalPort() + "/jobs/" + UUID.randomUUID()))
            .header("Authorization", adminAuthHeader)
            .GET().build(),
        HttpResponse.BodyHandlers.ofString());
    assertEquals(404, response.statusCode(), response.body());
  }

  @Test
  public void inclusionSubgraphCommandRefusesNonAdmins() {
    PermissionMatrix matrix = new PermissionMatrix("http://localhost:" + SERVER.getLocalPort(), actors);
    matrix.when("POST", "/command/regenerate-inclusion-subgraph")
        .expect(ANONYMOUS, 401)
        .expect(OWNER, 403)
        .expect(OTHER_USER, 403);
    matrix.when("GET", "/jobs")
        .expect(ANONYMOUS, 401)
        .expect(OWNER, 403)
        .expect(OTHER_USER, 403);
    matrix.when("GET", "/jobs/00000000-0000-0000-0000-000000000000")
        .expect(ANONYMOUS, 401)
        .expect(OWNER, 403)
        .expect(OTHER_USER, 403);
    // The job's status moved to /jobs/{id}, and the path it had under the command is gone.
    matrix.when("GET", "/command/regenerate-inclusion-subgraph/00000000-0000-0000-0000-000000000000")
        .expect(ANONYMOUS, 404)
        .expect(OWNER, 404)
        .expect(OTHER_USER, 404);
    matrix.verify();
  }

}
