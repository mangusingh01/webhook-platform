package dev.mangu.webhooks;

import java.util.*;
import java.util.concurrent.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT, properties={"platform.worker-enabled=false","platform.max-attempts=3","platform.base-backoff-ms=10","platform.max-backoff-ms=100"})
class DeliveryTest {
    @Container static final PostgreSQLContainer<?> pg=new PostgreSQLContainer<>("postgres:17-alpine");
    @DynamicPropertySource static void db(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url",pg::getJdbcUrl); r.add("spring.datasource.username",pg::getUsername); r.add("spring.datasource.password",pg::getPassword);
    }
    @Autowired org.springframework.boot.test.web.client.TestRestTemplate http;
    @Autowired Store store;
    @Autowired JdbcTemplate db;
    @Autowired Worker worker;
    @Autowired Api api;
    @BeforeEach void clear() { db.execute("TRUNCATE attempts,deliveries,events,customers CASCADE"); }
    UUID customer() {
        return (UUID)api.create(new Api.NewCustomer("test","http://localhost:9090/hook",1000)).get("id");
    }
    void ready() { db.update("UPDATE customers SET next_allowed_at='-infinity'"); db.update("UPDATE deliveries SET due_at='-infinity'"); }
    @Test void concurrentIdempotencyCreatesExactlyOneEventAndJob() throws Exception {
        UUID c=customer();
        try (var threads=Executors.newFixedThreadPool(12)) {
            var futures=new ArrayList<Future<Store.Accepted>>();
            for (int i=0;i<30;i++) futures.add(threads.submit(() -> store.accept(c,"same","{\"a\":1}")));
            Set<UUID> ids=new HashSet<>(); for (var f:futures) ids.add(f.get().eventId());
            assertEquals(1,ids.size());
        }
        assertEquals(1,db.queryForObject("SELECT count(*) FROM deliveries",Integer.class));
        assertThrows(org.springframework.web.server.ResponseStatusException.class,() -> store.accept(c,"same","{}"));
    }
    @Test void jobInsertFailureRollsBackEvent() {
        UUID c=customer();
        db.execute("ALTER TABLE deliveries ADD CONSTRAINT forced_failure CHECK (false) NOT VALID");
        try { assertThrows(Exception.class,() -> store.accept(c,"rollback","{}")); }
        finally { db.execute("ALTER TABLE deliveries DROP CONSTRAINT forced_failure"); }
        assertEquals(0,db.queryForObject("SELECT count(*) FROM events",Integer.class));
    }
    @Test void concurrentWorkersClaimOnlyOnePerCustomer() throws Exception {
        UUID c=customer(); for(int i=0;i<20;i++) store.accept(c,"k"+i,"{}");
        try (var threads=Executors.newFixedThreadPool(16)) {
            var futures=new ArrayList<Future<Store.Claim>>();
            for(int i=0;i<32;i++) futures.add(threads.submit(store::claim));
            int claimed=0; for(var f:futures) if(f.get()!=null) claimed++;
            assertEquals(1,claimed);
        }
    }
    @Test void crashedLeaseIsRecoveredAndOldOwnerIsFenced() {
        UUID c=customer(); store.accept(c,"x","{}");
        var old=store.claim();
        db.update("UPDATE deliveries SET lease_until=clock_timestamp()-interval '1 second'"); ready();
        var fresh=store.claim();
        assertEquals(old.deliveryId(),fresh.deliveryId()); assertNotEquals(old.token(),fresh.token());
        assertFalse(store.finish(old,200,null)); assertTrue(store.finish(fresh,200,null));
        assertEquals("UNKNOWN",db.queryForObject("SELECT outcome FROM attempts WHERE id=?",String.class,old.token()));
    }
    @Test void retryExhaustionReplayPreservesEventAndHistory() {
        UUID c=customer(); UUID e=store.accept(c,"x","{}").eventId();
        for(int i=0;i<3;i++) { ready(); assertTrue(store.finish(store.claim(),503,null)); }
        assertEquals("FAILED",db.queryForObject("SELECT state FROM deliveries",String.class));
        store.replay(c,e);
        assertThrows(org.springframework.web.server.ResponseStatusException.class,() -> store.replay(c,e));
        ready(); var claim=store.claim(); assertEquals(e,claim.eventId()); store.finish(claim,200,null);
        assertEquals(4,db.queryForObject("SELECT count(*) FROM attempts",Integer.class));
        assertEquals(2,db.queryForObject("SELECT count(*) FROM deliveries",Integer.class));
    }
    @Test void expiredFinalAttemptTerminatesWithoutSendingAgain() {
        UUID c=customer(); store.accept(c,"x","{}");
        for(int i=0;i<3;i++) { ready(); assertNotNull(store.claim()); db.update("UPDATE deliveries SET lease_until='-infinity'"); }
        ready(); assertNull(store.claim());
        assertEquals("FAILED",db.queryForObject("SELECT state FROM deliveries",String.class));
        assertEquals(3,db.queryForObject("SELECT count(*) FROM attempts WHERE outcome='UNKNOWN'",Integer.class));
    }
    @Test void rateLimitFairnessAndSlowTenantIsolation() {
        UUID overloaded=customer(),healthy=customer(),slow=customer();
        for(int i=0;i<10;i++) store.accept(overloaded,"x"+i,"{}");
        store.accept(healthy,"h","{}"); store.accept(slow,"s","{}");
        var claims=List.of(store.claim(),store.claim(),store.claim());
        assertEquals(Set.of(overloaded,healthy,slow),new HashSet<>(claims.stream().map(Store.Claim::customerId).toList()));
        assertNull(store.claim());
        var h=claims.stream().filter(c -> c.customerId().equals(healthy)).findFirst().orElseThrow();
        store.finish(h,200,null); store.accept(healthy,"h2","{}"); ready();
        assertEquals(healthy,store.claim().customerId());
        db.update("UPDATE customers SET next_allowed_at=clock_timestamp()+interval '1 hour'");
        assertNull(store.claim());
    }
    @Test void rotationSignsWithBothSecretsDuringGrace() {
        UUID c=customer(); String old=db.queryForObject("SELECT secret FROM customers WHERE id=?",String.class,c);
        String fresh=(String)api.rotate(c,new Api.Rotation(60)).get("secret");
        store.accept(c,"x","{}"); var claim=store.claim();
        assertEquals(old,claim.previousSecret()); assertEquals(fresh,claim.secret());
        assertThrows(org.springframework.web.server.ResponseStatusException.class,() -> api.rotate(c,new Api.Rotation(60)));
        store.finish(claim,503,null); ready(); db.update("UPDATE customers SET previous_until='-infinity'");
        assertNull(store.claim().previousSecret());
    }
    @Test void httpDeliverySignsExactPayloadAndDoesNotFollowRedirects() throws Exception {
        var server=HttpServer.create(new InetSocketAddress("localhost",0),0);
        var seen=new ArrayList<String>();
        server.createContext("/hook",exchange -> {
            String body=new String(exchange.getRequestBody().readAllBytes(),StandardCharsets.UTF_8);
            String id=exchange.getRequestHeaders().getFirst("Webhook-Id");
            long t=Long.parseLong(exchange.getRequestHeaders().getFirst("Webhook-Timestamp"));
            String secret=db.queryForObject("SELECT secret FROM customers LIMIT 1",String.class);
            seen.add(exchange.getRequestHeaders().getFirst("Webhook-Signature"));
            assertEquals("v1="+Signing.sign(secret,t,UUID.fromString(id),body),seen.getLast());
            exchange.getResponseHeaders().add("Location","/must-not-follow"); exchange.sendResponseHeaders(302,-1); exchange.close();
        });
        server.start();
        try {
            UUID c=customer(); db.update("UPDATE customers SET endpoint=? WHERE id=?","http://localhost:"+server.getAddress().getPort()+"/hook",c);
            store.accept(c,"x","{ \"exact\": true }"); worker.deliver(store.claim());
            assertEquals(1,seen.size()); assertEquals("FAILED",db.queryForObject("SELECT state FROM deliveries",String.class));
        } finally { server.stop(0); }
    }
    @Test void backoffStaysInExponentialJitterBounds() {
        for(int attempt=1;attempt<20;attempt++) for(int i=0;i<100;i++) {
            long cap=Math.min(100,10L<<Math.min(30,attempt-1)); long delay=store.backoff(attempt);
            assertTrue(delay>=cap/2 && delay<=cap);
        }
    }

    @Test void restApiEnforcesAuthValidationAndIdempotency() {
        UUID c=customer(); String path="/v1/customers/"+c+"/events";
        assertEquals(401,http.postForEntity(path,"{}",String.class).getStatusCode().value());
        var headers=new org.springframework.http.HttpHeaders();
        headers.set("X-Api-Key","local-development-key"); headers.set("Idempotency-Key","api-key");
        headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
        var req=new org.springframework.http.HttpEntity<>("{}",headers);
        assertEquals(202,http.postForEntity(path,req,String.class).getStatusCode().value());
        assertEquals(200,http.postForEntity(path,req,String.class).getStatusCode().value());
        assertEquals(409,http.postForEntity(path,new org.springframework.http.HttpEntity<>("{\"x\":1}",headers),String.class).getStatusCode().value());
        assertEquals(400,http.postForEntity(path,new org.springframework.http.HttpEntity<>("invalid",headers),String.class).getStatusCode().value());
        assertEquals(413,http.postForEntity(path,new org.springframework.http.HttpEntity<>("x".repeat(65537),headers),String.class).getStatusCode().value());
    }
    @Test void rateReservationSurvivesSuccessfulCompletion() {
        UUID c=(UUID)api.create(new Api.NewCustomer("rate","http://localhost:9090/hook",1)).get("id");
        store.accept(c,"a","{}"); store.accept(c,"b","{}");
        store.finish(store.claim(),200,null);
        assertNull(store.claim());
        db.update("UPDATE customers SET next_allowed_at='-infinity'");
        assertNotNull(store.claim());
    }
    @Test void backlogAdmissionAndReplayAreBounded() {
        UUID c=customer(); int old=store.cfg.backlogLimit; store.cfg.backlogLimit=1;
        try {
            var event=store.accept(c,"a","{}");
            assertTrue(store.accept(c,"a","{}").duplicate());
            assertThrows(org.springframework.web.server.ResponseStatusException.class,() -> store.accept(c,"b","{}"));
            store.finish(store.claim(),400,null);
            store.accept(c,"b","{}");
            assertThrows(org.springframework.web.server.ResponseStatusException.class,() -> store.replay(c,event.eventId()));
        } finally { store.cfg.backlogLimit=old; }
    }
    @Test void fullQueueRotatesAcrossEligibleCustomers() {
        var customers=List.of(customer(),customer(),customer());
        for(var c:customers) for(int i=0;i<3;i++) store.accept(c,"k"+i,"{}");
        var firstRound=new HashSet<UUID>();
        for(int i=0;i<3;i++) {
            ready(); var c=store.claim(); firstRound.add(c.customerId()); store.finish(c,200,null);
        }
        assertEquals(new HashSet<>(customers),firstRound);
    }
    @Test void timeoutReleasesCustomerForRetry() throws Exception {
        var server=HttpServer.create(new InetSocketAddress("localhost",0),0);
        server.createContext("/slow",exchange -> {
            try { Thread.sleep(3000); exchange.sendResponseHeaders(200,-1); }
            catch (Exception ignored) {} finally { exchange.close(); }
        });
        server.start();
        try {
            UUID c=customer(); db.update("UPDATE customers SET endpoint=? WHERE id=?","http://localhost:"+server.getAddress().getPort()+"/slow",c);
            store.accept(c,"timeout","{}");
            long start=System.nanoTime(); worker.deliver(store.claim());
            assertTrue((System.nanoTime()-start)/1e9<2.8);
            assertEquals("PENDING",db.queryForObject("SELECT state FROM deliveries",String.class));
            assertEquals("HttpTimeoutException",db.queryForObject("SELECT error FROM attempts",String.class));
        } finally { server.stop(0); }
    }

    @Test void lostAcknowledgementRetriesSameEventAndReceiverDeduplicates() throws Exception {
        var effects=ConcurrentHashMap.<String>newKeySet();
        var requests=new java.util.concurrent.atomic.AtomicInteger();
        var server=HttpServer.create(new InetSocketAddress("localhost",0),0);
        server.createContext("/dedup",exchange -> {
            exchange.getRequestBody().readAllBytes();
            requests.incrementAndGet(); effects.add(exchange.getRequestHeaders().getFirst("Webhook-Id"));
            exchange.sendResponseHeaders(200,-1); exchange.close();
        }); server.start();
        try {
            UUID c=customer(); String url="http://localhost:"+server.getAddress().getPort()+"/dedup";
            db.update("UPDATE customers SET endpoint=? WHERE id=?",url,c);
            UUID event=store.accept(c,"lost-ack","{}").eventId();
            var old=store.claim();
            // Receiver succeeds, then the worker dies before recording completion.
            try(var client=java.net.http.HttpClient.newHttpClient()) {
                var request=java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
                    .header("Webhook-Id",event.toString()).POST(java.net.http.HttpRequest.BodyPublishers.ofString("{}")).build();
                assertEquals(200,client.send(request,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());
            }
            db.update("UPDATE deliveries SET lease_until='-infinity'"); ready();
            var recovered=store.claim(); worker.deliver(recovered);
            assertEquals(2,requests.get()); assertEquals(Set.of(event.toString()),effects);
            assertEquals("DELIVERED",db.queryForObject("SELECT state FROM deliveries",String.class));
            assertFalse(store.finish(old,200,null));
        } finally { server.stop(0); }
    }
}
