package com.eventstore.upcasting;

public enum UpcastingDepth {
    V1(0),
    V2(3),
    V3(9);

    private final int transformationCount;

    UpcastingDepth(int transformationCount) {
        this.transformationCount = transformationCount;
    }

    public int transformationCount() {
        return transformationCount;
    }
}
