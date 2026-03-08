package com.carrera.dcache.cluster;

public enum NodeState {
    JOINING,
    ALIVE,
    SUSPECT,
    DEAD,
    LEAVING
}
