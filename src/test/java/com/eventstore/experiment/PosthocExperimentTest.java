package com.eventstore.experiment;

import com.eventstore.event.StoredEvent;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PosthocExperimentTest {
    @Test
    void nineRenamesPreserveEventIdentityPayloadSizeAndOriginal() {
        var data = JsonNodeFactory.instance.objectNode().putNull("rename0").put("amount", 42);
        var original = new StoredEvent(UUID.randomUUID(), UUID.randomUUID(), 1,
                "MoneyDeposited", 1, Instant.EPOCH, data);

        var result = EqualLengthRenaming.toVersion(10).upcast(List.of(original)).getFirst();
        assertEquals(10, result.version());
        assertEquals(original.eventId(), result.eventId());
        assertEquals(original.aggregateId(), result.aggregateId());
        assertEquals(original.sequenceNumber(), result.sequenceNumber());
        assertEquals(original.timestamp(), result.timestamp());
        assertEquals(original.eventType(), result.eventType());
        assertEquals(data.toString().length(), result.data().toString().length());
        assertTrue(result.data().get("rename9").isNull());
        assertFalse(result.data().has("rename0"));
        assertEquals(42, result.data().get("amount").asInt());
        assertTrue(data.has("rename0"));
    }

    @Test
    void followupMatricesPreserveCasesAndReverseH4StrategyBlocks() {
        assertEquals(105, ExperimentCase.matrix().size());
        var h2 = ExperimentCase.posthocMatrix("h2");
        assertEquals(2, h2.size());
        assertTrue(h2.stream().allMatch(test -> test.versions() == 10 && test.change() == ExperimentCase.Change.RENAME));
        assertEquals(33, ExperimentCase.posthocMatrix("h3").size());
        assertEquals(5, ExperimentCase.posthocMatrix("rq1").size());
        var h4 = ExperimentCase.posthocMatrix("h4");
        assertEquals(16, h4.size());
        assertTrue(h4.subList(0, 8).stream().allMatch(test -> test.strategy() == ExperimentCase.Strategy.COPY_AND_TRANSFORM));
        assertTrue(h4.subList(8, 16).stream().allMatch(test -> test.strategy() == ExperimentCase.Strategy.UPCASTING));
    }
}
