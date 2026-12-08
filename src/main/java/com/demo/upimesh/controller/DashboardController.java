package com.demo.upimesh.controller;

import com.demo.upimesh.model.LedgerEntryRepository;
import org.springframework.ui.Model;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class DashboardController {

    @Autowired
    private LedgerEntryRepository ledgerEntries;

    @GetMapping("/")
    public String home() {
        return "dashboard";
    }

    @GetMapping("/ledger")
    public String ledger(Model model) {
        model.addAttribute("entries", ledgerEntries.findAllByOrderByCreatedAtDesc());
        return "ledger";
    }
}
