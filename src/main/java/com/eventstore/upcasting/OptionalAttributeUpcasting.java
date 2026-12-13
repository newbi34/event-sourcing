package com.eventstore.upcasting;

import java.util.List;

/** Schema migrations shared by replay and copy-and-transform. */
public final class OptionalAttributeUpcasting {
    private static final List<OptionalAttributeUpcaster> MIGRATIONS = List.of(
            new OptionalAttributeUpcaster.AddSourceSystem(),
            new OptionalAttributeUpcaster.AddChannel(),
            new OptionalAttributeUpcaster.AddCorrelationId(),
            new OptionalAttributeUpcaster.AddCausationId(),
            new OptionalAttributeUpcaster.AddActorId(),
            new OptionalAttributeUpcaster.AddRequestId(),
            new OptionalAttributeUpcaster.AddTenantId(),
            new OptionalAttributeUpcaster.AddTraceId(),
            new OptionalAttributeUpcaster.AddExternalReference());

    private OptionalAttributeUpcasting() {
    }

    public static List<String> attributes() {
        return MIGRATIONS.stream().map(OptionalAttributeUpcaster::attribute).toList();
    }

    public static UpcastingChain toVersion(int targetVersion) {
        if (targetVersion < 1 || targetVersion > MIGRATIONS.size() + 1) {
            throw new IllegalArgumentException("Unsupported schema version: " + targetVersion);
        }
        return new UpcastingChain(List.copyOf(MIGRATIONS.subList(0, targetVersion - 1)));
    }
}
