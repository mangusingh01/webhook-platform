package dev.mangu.webhooks;

import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import static org.springframework.http.HttpStatus.*;

@Service
public class Store {
    final JdbcTemplate db;
    final TransactionTemplate tx;
    final Settings cfg;
    public Store(JdbcTemplate db, TransactionTemplate tx, Settings cfg) {
        this.db=db; this.tx=tx; this.cfg=cfg;
    }
    public record Accepted(UUID eventId, boolean duplicate) {}
    public record Claim(UUID deliveryId, UUID eventId, UUID customerId, UUID token, int attempt,
                        String endpoint, String payload, String secret, String previousSecret) {}

    void lockCustomer(UUID id) {
        if (db.queryForList("SELECT id FROM customers WHERE id=? FOR UPDATE", id).isEmpty())
            throw new ResponseStatusException(NOT_FOUND, "Customer not found");
    }
    void checkBacklog(UUID customer) {
        if (db.queryForObject("SELECT count(*) FROM deliveries WHERE customer_id=? AND state IN ('PENDING','IN_FLIGHT')", Long.class, customer) >= cfg.backlogLimit)
            throw new ResponseStatusException(TOO_MANY_REQUESTS, "Customer backlog limit reached");
    }
    public Accepted accept(UUID customer, String key, String payload) {
        return tx.execute(status -> {
            lockCustomer(customer);
            var existing=db.queryForList("SELECT id,payload FROM events WHERE customer_id=? AND idempotency_key=?", customer,key);
            if (!existing.isEmpty()) {
                if (!existing.getFirst().get("payload").equals(payload))
                    throw new ResponseStatusException(CONFLICT,"Idempotency key reused with different payload");
                return new Accepted((UUID)existing.getFirst().get("id"),true);
            }
            checkBacklog(customer);
            UUID event=UUID.randomUUID();
            db.update("INSERT INTO events(id,customer_id,idempotency_key,payload) VALUES (?,?,?,?)",event,customer,key,payload);
            db.update("INSERT INTO deliveries(id,event_id,customer_id,state) VALUES (?,?,?,'PENDING')",UUID.randomUUID(),event,customer);
            return new Accepted(event,false);
        });
    }
    public UUID replay(UUID customer, UUID event) {
        return tx.execute(status -> {
            lockCustomer(customer);
            var rows=db.queryForList("SELECT * FROM deliveries WHERE event_id=? AND customer_id=? ORDER BY generation DESC LIMIT 1 FOR UPDATE",event,customer);
            if (rows.isEmpty()) throw new ResponseStatusException(NOT_FOUND,"Event not found");
            var last=rows.getFirst();
            if (!last.get("state").equals("FAILED")) throw new ResponseStatusException(CONFLICT,"Only terminal failed events can be replayed");
            checkBacklog(customer);
            UUID id=UUID.randomUUID();
            db.update("INSERT INTO deliveries(id,event_id,customer_id,generation,state) VALUES (?,?,?,?,'PENDING')", id,event,customer,(Integer)last.get("generation")+1);
            return id;
        });
    }
    // Every mutation of a customer's queue takes the same customer lock first.
    // SKIP LOCKED permits independent workers without holding a transaction during HTTP.
    public Claim claim() {
        return tx.execute(status -> {
            var customers=db.queryForList("""
                SELECT c.* FROM customers c
                WHERE c.next_allowed_at <= clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.customer_id=c.id
                    AND d.state='IN_FLIGHT' AND d.lease_until > clock_timestamp())
                AND EXISTS (SELECT 1 FROM deliveries d WHERE d.customer_id=c.id
                    AND ((d.state='PENDING' AND d.due_at<=clock_timestamp())
                    OR (d.state='IN_FLIGHT' AND d.lease_until<=clock_timestamp())))
                ORDER BY c.turn,c.id LIMIT 1 FOR UPDATE OF c SKIP LOCKED
                """);
            if (customers.isEmpty()) return null;
            var c=customers.getFirst(); UUID customer=(UUID)c.get("id");
            // Recheck with a fresh READ COMMITTED snapshot after acquiring the lock.
            // Another claimant may have committed between the selection snapshot and lock acquisition.
            if (Boolean.TRUE.equals(db.queryForObject("SELECT next_allowed_at>clock_timestamp() OR EXISTS (SELECT 1 FROM deliveries WHERE customer_id=? AND state='IN_FLIGHT' AND lease_until>clock_timestamp()) FROM customers WHERE id=?",Boolean.class,customer,customer))) return null;
            var jobs=db.queryForList("""
                SELECT d.*,e.payload FROM deliveries d JOIN events e ON e.id=d.event_id
                WHERE d.customer_id=? AND ((d.state='PENDING' AND d.due_at<=clock_timestamp())
                OR (d.state='IN_FLIGHT' AND d.lease_until<=clock_timestamp()))
                ORDER BY d.due_at,d.id LIMIT 1 FOR UPDATE OF d
                """,customer);
            if (jobs.isEmpty()) return null;
            var d=jobs.getFirst();
            UUID id=(UUID)d.get("id"); int attempt=(Integer)d.get("attempts");
            db.update("UPDATE customers SET turn=nextval('scheduling_turn'),next_allowed_at=clock_timestamp()+(1000.0/rate_per_second)*interval '1 millisecond' WHERE id=?",customer);
            if (d.get("state").equals("IN_FLIGHT")) {
                db.update("UPDATE attempts SET outcome='UNKNOWN',finished_at=clock_timestamp(),error='Lease expired; receiver outcome unknown' WHERE id=? AND outcome='STARTED'",d.get("token"));
            }
            if (attempt>=cfg.maxAttempts) {
                db.update("UPDATE deliveries SET state='FAILED',token=NULL,lease_until=NULL,completed_at=clock_timestamp() WHERE id=?",id);
                return null;
            }
            UUID token=UUID.randomUUID();
            db.update("UPDATE deliveries SET state='IN_FLIGHT',attempts=attempts+1,token=?,lease_until=clock_timestamp()+?*interval '1 millisecond' WHERE id=?",token,cfg.leaseMs,id);
            db.update("INSERT INTO attempts(id,delivery_id,attempt_no) VALUES (?,?,?)",token,id,attempt+1);
            String previous=db.queryForObject("SELECT CASE WHEN previous_until>clock_timestamp() THEN previous_secret END FROM customers WHERE id=?",String.class,customer);
            return new Claim(id,(UUID)d.get("event_id"),customer,token,attempt+1,(String)c.get("endpoint"),(String)d.get("payload"),(String)c.get("secret"),previous);
        });
    }
    public boolean finish(Claim c, Integer httpStatus, String error) {
        return Boolean.TRUE.equals(tx.execute(status -> {
            lockCustomer(c.customerId());
            var rows=db.queryForList("SELECT id FROM deliveries WHERE id=? AND token=? AND state='IN_FLIGHT' AND lease_until>clock_timestamp() FOR UPDATE",c.deliveryId(),c.token());
            if (rows.isEmpty()) return false; // A stale worker cannot overwrite the new owner's result.
            boolean success=httpStatus!=null && httpStatus>=200 && httpStatus<300;
            boolean retry=httpStatus==null || httpStatus==408 || httpStatus==429 || httpStatus>=500;
            String next=success ? "DELIVERED" : (!retry || c.attempt()>=cfg.maxAttempts ? "FAILED":"PENDING");
            db.update("UPDATE attempts SET outcome=?,http_status=?,error=?,finished_at=clock_timestamp() WHERE id=?",success?"SUCCESS":"FAILURE",httpStatus,error,c.token());
            db.update("""
                UPDATE deliveries SET state=?,token=NULL,lease_until=NULL,
                due_at=clock_timestamp()+?*interval '1 millisecond',
                completed_at=CASE WHEN ?='PENDING' THEN NULL ELSE clock_timestamp() END WHERE id=?
                """,next,backoff(c.attempt()),next,c.deliveryId());
            return true;
        }));
    }
    long backoff(int attempt) {
        long cap=Math.min(cfg.maxBackoffMs,(long)cfg.baseBackoffMs << Math.min(30,attempt-1));
        return ThreadLocalRandom.current().nextLong(Math.max(1,cap/2),Math.max(2,cap+1));
    }
}
