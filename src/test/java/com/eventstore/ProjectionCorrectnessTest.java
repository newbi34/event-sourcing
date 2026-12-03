package com.eventstore;

import com.eventstore.event.NewEvent;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;
import com.eventstore.generator.GeneratedAggregate;
import com.eventstore.projection.AccountStateProjection;
import com.eventstore.projection.CustomerAccountsProjection;
import com.eventstore.upcasting.AccountEventUpcaster;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ProjectionCorrectnessTest {
    @Test
    void projectionsMatchForOriginalAndSupportedUpcastStreams() {
        List<List<StoredEvent>> sourceStreams = generatedStreams();
        List<StoredEvent> sourceEvents = flatten(sourceStreams);
        AccountStateProjection accountStateProjection = new AccountStateProjection();
        CustomerAccountsProjection customerAccountsProjection =
                new CustomerAccountsProjection();
        var expectedAccountStates = accountStateProjection.rebuild(sourceEvents);
        var expectedCustomerAccounts = customerAccountsProjection.rebuild(sourceEvents);

        for (AccountEventUpcaster.Transformation transformation
                : AccountEventUpcaster.Transformation.values()) {
            List<StoredEvent> upcastedEvents = new ArrayList<>();
            AccountEventUpcaster upcaster = new AccountEventUpcaster(
                    transformation, EventGenerator.DEFAULT_T4_WINDOW);
            for (List<StoredEvent> sourceStream : sourceStreams) {
                upcastedEvents.addAll(upcaster.upcast(sourceStream));
            }

            assertEquals(
                    expectedAccountStates,
                    accountStateProjection.rebuild(upcastedEvents),
                    transformation + " must preserve AccountStateProjection");
            assertEquals(
                    expectedCustomerAccounts,
                    customerAccountsProjection.rebuild(upcastedEvents),
                    transformation + " must preserve CustomerAccountsProjection");
        }
    }

    private static List<List<StoredEvent>> generatedStreams() {
        List<List<StoredEvent>> streams = new ArrayList<>();
        for (GeneratedAggregate aggregate : EventGenerator.generateEvents(
                EventGenerator.DEFAULT_SEED,
                8,
                100,
                EventGenerator.DEFAULT_T4_WINDOW)) {
            Instant baseTimestamp = Instant.parse("2026-01-01T00:00:00Z");
            List<StoredEvent> events = new ArrayList<>(aggregate.events().size());
            for (int index = 0; index < aggregate.events().size(); index++) {
                NewEvent event = aggregate.events().get(index);
                long sequence = index + 1L;
                UUID eventId = UUID.nameUUIDFromBytes(
                        (aggregate.aggregateId() + ":" + sequence)
                                .getBytes(StandardCharsets.UTF_8));
                events.add(new StoredEvent(
                        eventId,
                        aggregate.aggregateId(),
                        sequence,
                        event.eventType(),
                        event.version(),
                        baseTimestamp.plusSeconds(sequence),
                        event.data()));
            }
            streams.add(List.copyOf(events));
        }
        return List.copyOf(streams);
    }

    private static List<StoredEvent> flatten(List<List<StoredEvent>> streams) {
        List<StoredEvent> events = new ArrayList<>();
        streams.forEach(events::addAll);
        return List.copyOf(events);
    }
}
