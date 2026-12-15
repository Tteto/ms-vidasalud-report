package cl.duoc.vidasalud.report.kafka;

import cl.duoc.vidasalud.report.exception.EventoInvalidoException;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.stream.Collectors;

@Component
public class ValidadorEventos {

    private final Validator validator;

    public ValidadorEventos(Validator validator) {
        this.validator = validator;
    }

    public <T> T validar(T payload) {
        if (payload == null) {
            throw new EventoInvalidoException("Mensaje sin contenido (payload null)");
        }
        Set<ConstraintViolation<T>> errores = validator.validate(payload);
        if (!errores.isEmpty()) {
            String detalle = errores.stream()
                    .map(e -> e.getPropertyPath() + " " + e.getMessage())
                    .sorted()
                    .collect(Collectors.joining("; "));
            throw new EventoInvalidoException("Payload inválido: " + detalle);
        }
        return payload;
    }
}
