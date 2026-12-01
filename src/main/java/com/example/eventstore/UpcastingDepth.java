package com.example.eventstore;

public enum UpcastingDepth {
    V1(0),
    V2(3),
    V3(10);

    private final int transformationCount;

    UpcastingDepth(int transformationCount) {
        this.transformationCount = transformationCount;
    }

    public int transformationCount() {
        return transformationCount;
    }
}
