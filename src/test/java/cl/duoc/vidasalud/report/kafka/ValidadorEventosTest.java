package cl.duoc.vidasalud.report.kafka;

import cl.duoc.vidasalud.report.exception.EventoInvalidoException;
import cl.duoc.vidasalud.report.kafka.dto.AtencionEventoDTO;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ValidadorEventosTest {

    private static ValidatorFactory factory;
    private static ValidadorEventos validador;

    @BeforeAll
    static void init() {
        factory = Validation.buildDefaultValidatorFactory();
        validador = new ValidadorEventos(factory.getValidator());
    }

    @AfterAll
    static void close() {
        factory.close();
    }

    @Test
    void aceptaUnEventoCompleto() {
        AtencionEventoDTO ok = new AtencionEventoDTO("e1", 1L, "pac-1", "Consulta general", 2L,
                "CONFIRMADA", LocalDateTime.now(), LocalDateTime.now());

        assertThat(validador.validar(ok)).isSameAs(ok);
    }

    @Test
    void rechazaEstadoDesconocidoYCamposFaltantes() {
        AtencionEventoDTO malo = new AtencionEventoDTO("e1", null, "pac-1", "Consulta general", 2L,
                "VOLANDO", null, LocalDateTime.now());

        assertThatThrownBy(() -> validador.validar(malo))
                .isInstanceOf(EventoInvalidoException.class)
                .hasMessageContaining("atencionId")
                .hasMessageContaining("estado");
    }

    @Test
    void rechazaPayloadNulo() {
        assertThatThrownBy(() -> validador.validar(null))
                .isInstanceOf(EventoInvalidoException.class);
    }
}
