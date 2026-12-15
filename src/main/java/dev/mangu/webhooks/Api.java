package dev.mangu.webhooks;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.*;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import static org.springframework.http.HttpStatus.*;

@RestController
@RequestMapping("/v1/customers")
public class Api {
    final Store store;
    final Settings cfg;
    public Api(Store store,Settings cfg) { this.store=store; this.cfg=cfg; }
    public record NewCustomer(@NotBlank @Size(max=100) String name,@NotBlank String endpoint,
                              @Min(1) @Max(1000) int ratePerSecond) {}
    public record Rotation(@Min(0) @Max(86400) int graceSeconds) {}
    static String secret() {
        byte[] bytes=new byte[32]; new SecureRandom().nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
    @PostMapping
    @ResponseStatus(CREATED)
    public Map<String,Object> create(@Valid @RequestBody NewCustomer input) {
        URI uri;
        try { uri=URI.create(input.endpoint()); }
        catch (IllegalArgumentException e) { throw new ResponseStatusException(BAD_REQUEST,"Invalid endpoint"); }
        if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) || uri.getHost()==null
            || uri.getRawUserInfo()!=null || uri.getFragment()!=null
            || Arrays.stream(cfg.allowedHosts.split(",")).map(String::trim).noneMatch(h -> h.equalsIgnoreCase(uri.getHost())))
            throw new ResponseStatusException(BAD_REQUEST,"Endpoint must use HTTP(S) and an operator-allowlisted hostname");
        UUID id=UUID.randomUUID(); String secret=secret();
        store.db.update("INSERT INTO customers(id,name,endpoint,secret,rate_per_second) VALUES (?,?,?,?,?)",id,input.name(),uri.toString(),secret,input.ratePerSecond());
        return Map.of("id",id,"secret",secret);
    }
    @PostMapping("/{customer}/rotate-secret")
    public Map<String,Object> rotate(@PathVariable UUID customer,@Valid @RequestBody Rotation input) {
        return store.tx.execute(s -> {
            store.lockCustomer(customer);
            Boolean active=store.db.queryForObject("SELECT previous_until>clock_timestamp() FROM customers WHERE id=?",Boolean.class,customer);
            if (Boolean.TRUE.equals(active)) throw new ResponseStatusException(CONFLICT,"Previous rotation grace period still active");
            String secret=secret();
            store.db.update("UPDATE customers SET previous_secret=secret,previous_until=clock_timestamp()+?*interval '1 second',secret=? WHERE id=?",input.graceSeconds(),secret,customer);
            return Map.of("secret",secret,"graceSeconds",input.graceSeconds());
        });
    }
    @PostMapping("/{customer}/events")
    public ResponseEntity<Store.Accepted> accept(@PathVariable UUID customer,
            @RequestHeader("Idempotency-Key") String key,@RequestBody String raw) {
        if (key.isBlank() || key.length()>200) throw new ResponseStatusException(BAD_REQUEST,"Idempotency-Key must contain 1–200 characters");
        if (raw.getBytes(StandardCharsets.UTF_8).length>65536) throw new ResponseStatusException(PAYLOAD_TOO_LARGE,"Payload limit is 64 KiB");
        try { new com.fasterxml.jackson.databind.ObjectMapper().readTree(raw).requiredAt(""); }
        catch (Exception e) { throw new ResponseStatusException(BAD_REQUEST,"Payload must be JSON"); }
        var result=store.accept(customer,key,raw);
        return ResponseEntity.status(result.duplicate()?OK:ACCEPTED).body(result);
    }
    @GetMapping("/{customer}/events")
    public List<Map<String,Object>> list(@PathVariable UUID customer,@RequestParam(defaultValue="0") int offset,
            @RequestParam(required=false) String state) {
        if (offset<0 || offset>1000000 || (state!=null && !Set.of("PENDING","IN_FLIGHT","DELIVERED","FAILED").contains(state)))
            throw new ResponseStatusException(BAD_REQUEST,"Invalid filter");
        return store.db.queryForList("""
            SELECT e.id,e.created_at,d.id AS delivery_id,d.state,d.attempts,d.generation,d.completed_at
            FROM events e JOIN LATERAL (SELECT * FROM deliveries WHERE event_id=e.id ORDER BY generation DESC LIMIT 1) d ON true
            WHERE e.customer_id=? AND (?::text IS NULL OR d.state=?)
            ORDER BY e.created_at DESC,e.id LIMIT 100 OFFSET ?
            """,customer,state,state,offset);
    }
    @GetMapping("/{customer}/events/{event}")
    public Map<String,Object> inspect(@PathVariable UUID customer,@PathVariable UUID event) {
        var events=store.db.queryForList("SELECT * FROM events WHERE id=? AND customer_id=?",event,customer);
        if (events.isEmpty()) throw new ResponseStatusException(NOT_FOUND,"Event not found");
        return Map.of("event",events.getFirst(),"deliveries",store.db.queryForList("SELECT * FROM deliveries WHERE event_id=? ORDER BY generation",event),
            "attempts",store.db.queryForList("SELECT a.* FROM attempts a JOIN deliveries d ON d.id=a.delivery_id WHERE d.event_id=? ORDER BY a.started_at",event));
    }
    @PostMapping("/{customer}/events/{event}/replay")
    @ResponseStatus(ACCEPTED)
    public Map<String,UUID> replay(@PathVariable UUID customer,@PathVariable UUID event) {
        return Map.of("deliveryId",store.replay(customer,event));
    }
}
