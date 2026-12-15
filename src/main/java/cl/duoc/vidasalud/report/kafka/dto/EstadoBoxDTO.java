package cl.duoc.vidasalud.report.kafka.dto;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.time.LocalDateTime;

public record EstadoBoxDTO(
        @NotNull @Positive Long boxId,
        boolean ocupado,
        Long atencionId,
        String prestacion,
        @NotNull LocalDateTime actualizadoEn
) {}
