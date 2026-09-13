package com.aegis.repository;

import com.aegis.model.IdempotencyKey;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

public interface IdempotencyRepository extends CrudRepository<IdempotencyKey, UUID> {

    @Query("SELECT * FROM idempotency_keys WHERE idempotency_key = :key")
    Optional<IdempotencyKey> findByKey(@Param("key") String key);

    @Modifying
    @Query("DELETE FROM idempotency_keys WHERE expires_at < NOW()")
    int deleteExpired();
}
