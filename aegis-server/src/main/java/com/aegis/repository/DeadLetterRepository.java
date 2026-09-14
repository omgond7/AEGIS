package com.aegis.repository;

import com.aegis.model.DeadLetterEntry;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface DeadLetterRepository extends CrudRepository<DeadLetterEntry, UUID> {

    @Query("SELECT * FROM dead_letter_queue WHERE (CAST(:workflowId AS UUID) IS NULL OR workflow_id = :workflowId) ORDER BY dead_lettered_at DESC LIMIT :limit OFFSET :offset")
    List<DeadLetterEntry> findFiltered(@Param("workflowId") UUID workflowId, @Param("limit") int limit, @Param("offset") int offset);

    @Query("""
        SELECT * FROM dead_letter_queue
        WHERE (CAST(:workflowId AS UUID) IS NULL OR workflow_id = :workflowId)
          AND (CAST(:lastSeenTimestamp AS TIMESTAMPTZ) IS NULL OR dead_lettered_at < :lastSeenTimestamp
               OR (dead_lettered_at = :lastSeenTimestamp AND id < :lastSeenId))
        ORDER BY dead_lettered_at DESC, id DESC
        LIMIT :limit
        """)
    List<DeadLetterEntry> findFilteredKeyset(
        @Param("workflowId") UUID workflowId,
        @Param("lastSeenTimestamp") Instant lastSeenTimestamp,
        @Param("lastSeenId") UUID lastSeenId,
        @Param("limit") int limit
    );

    @Query("SELECT COUNT(*) FROM dead_letter_queue WHERE (CAST(:workflowId AS UUID) IS NULL OR workflow_id = :workflowId)")
    long countFiltered(@Param("workflowId") UUID workflowId);

    @Query("SELECT COUNT(*) FROM dead_letter_queue")
    long countTotal();
}
