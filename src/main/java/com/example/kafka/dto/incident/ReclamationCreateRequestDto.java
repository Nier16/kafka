package com.example.kafka.dto.incident;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@NoArgsConstructor
@AllArgsConstructor
@Getter
@Setter
public class ReclamationCreateRequestDto {
    protected String automatAppId;
    protected String siteCode;
    protected String reclamationAppId;
}
