package org.example.kafka.service;

import java.util.List;

import org.example.kafka.exception.VeiculoInvalidoException;
import org.example.kafka.model.Veiculo;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class VeiculoValidator {

    private final List<String> marcasBloqueadas;

    public VeiculoValidator(@Value("${app.veiculos.marcas-bloqueadas}") List<String> marcasBloqueadas) {
        this.marcasBloqueadas = marcasBloqueadas.stream().map(String::trim).toList();
    }

    public void validar(Veiculo veiculo) {
        boolean bloqueada = marcasBloqueadas.stream()
                .anyMatch(marca -> marca.equalsIgnoreCase(veiculo.marca()));

        if (bloqueada) {
            throw new VeiculoInvalidoException(
                    "Veiculo %s reprovado: marca %s nao permitida".formatted(veiculo.placa(), veiculo.marca()));
        }
    }
}
