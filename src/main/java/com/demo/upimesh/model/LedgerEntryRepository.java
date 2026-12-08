package com.demo.upimesh.model;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface LedgerEntryRepository
        extends JpaRepository<LedgerEntry, Long> {

    List<LedgerEntry> findByPacketHash(String packetHash);

    List<LedgerEntry> findAllByOrderByCreatedAtDesc();
}
