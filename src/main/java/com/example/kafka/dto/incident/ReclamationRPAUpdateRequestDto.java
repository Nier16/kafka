package com.example.kafka.dto.incident;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@AllArgsConstructor
@Getter
@Setter
@NoArgsConstructor
public class ReclamationRPAUpdateRequestDto extends ReclamationCreateRequestDto {
    private String uuid;
    private Boolean incident;
}
