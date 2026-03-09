package com.example.kafka.controller;

import com.example.kafka.dto.incident.ReclamationCreateRequestDto;
import com.example.kafka.dto.incident.ReclamationRPAUpdateRequestDto;
import com.example.kafka.dto.incident.ReclamationResponseDto;
import com.example.kafka.mapper.GenericMapper;
import com.example.kafka.model.Reclamation;
import com.example.kafka.service.ReclamationService;
import lombok.AllArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@AllArgsConstructor
@RestController
@RequestMapping("/reclamation")
public class ReclamationController {

    private final ReclamationService reclamationService;
    private final GenericMapper genericMapper;

    @PostMapping
    public ResponseEntity<ReclamationResponseDto> create(@RequestBody ReclamationCreateRequestDto reclamationCreate) {
        final var reclamation = reclamationService.createReclamation(genericMapper.map(reclamationCreate, Reclamation.class));
        return ResponseEntity.status(HttpStatus.CREATED).body(genericMapper.map(reclamation, ReclamationResponseDto.class));
    }

    @GetMapping("/new")
    public ResponseEntity<List<ReclamationResponseDto>> getNewReclamations() {
        final var reclamations = reclamationService.getNewReclamations();
        final var res = reclamations.stream()
                .map(reclamation -> genericMapper.map(reclamation, ReclamationResponseDto.class))
                .toList();
        return ResponseEntity.ok(res);
    }

    @PutMapping("/rpa-update")
    public ResponseEntity<Void> rpaIncidentUpdate(@RequestBody List<ReclamationRPAUpdateRequestDto> updateList) {
        final var reclamations = updateList.stream()
                .map(r -> genericMapper.map(r, Reclamation.class))
                .toList();
        this.reclamationService.rpaUpdateReclamation(reclamations);
        return ResponseEntity.ok(null);
    }

    @PostMapping("/mock-create")
    public ResponseEntity<Void> mockCreate(Reclamation reclamation) {
        this.reclamationService.createReclamation(reclamation);
        return ResponseEntity.status(HttpStatus.CREATED).body(null);
    }
}
