package cl.duoc.vidasalud.report.kafka.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.time.LocalDateTime;

public record AtencionEventoDTO(
        @NotBlank String eventoId,
        @NotNull @Positive Long atencionId,
        @NotBlank String pacienteId,
        @NotBlank String prestacion,
        @NotNull @Positive Long boxId,
        @NotNull
        @Pattern(regexp = "SOLICITADA|CONFIRMADA|EN_ESPERA|EN_ATENCION|CERRADA|CANCELADA",
                 message = "no es un estado de atención válido")
        String estado,
        LocalDateTime fechaAtencion,
        @NotNull LocalDateTime ocurridoEn
) {}
