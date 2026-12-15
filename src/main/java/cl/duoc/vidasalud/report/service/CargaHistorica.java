package cl.duoc.vidasalud.report.service;

import cl.duoc.vidasalud.report.entity.ReporteEvento;
import cl.duoc.vidasalud.report.repository.ReporteEventoRepository;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Component;

@Component
public class CargaHistorica implements SmartInitializingSingleton {

    private final ReporteEventoRepository repository;
    private final IndicadoresService indicadores;

    public CargaHistorica(ReporteEventoRepository repository, IndicadoresService indicadores) {
        this.repository = repository;
        this.indicadores = indicadores;
    }

    @Override
    // recupera los KPIs guardados al reiniciar
    public void afterSingletonsInstantiated() {
        repository.findAll(Sort.by("ocurridoEn")).stream()
                .map(ReporteEvento::aEvento)
                .forEach(indicadores::registrarEventoAtencion);
    }
}
