package com.example.kafka.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@AllArgsConstructor
@Getter
@Setter
@NoArgsConstructor
@Entity
public class Reclamation {
    @Id
    private String uuid;
    private String automatAppId;
    private String siteCode;
    private String reclamationAppId;
    private Boolean incident;
}
