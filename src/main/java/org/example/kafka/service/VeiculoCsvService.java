package org.example.kafka.service;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.example.kafka.model.Veiculo;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Service;

/**
 * Le o arquivo CSV de veiculos. Formato esperado (com cabecalho):
 * <pre>placa,marca,modelo,ano</pre>
 */
@Service
public class VeiculoCsvService {

    private static final String SEPARADOR = ",";

    private final Resource arquivoCsv;

    public VeiculoCsvService(@Value("${app.veiculos.csv}") Resource arquivoCsv) {
        this.arquivoCsv = arquivoCsv;
    }

    public List<Veiculo> lerVeiculos() {
        List<Veiculo> veiculos = new ArrayList<>();

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(arquivoCsv.getInputStream(), StandardCharsets.UTF_8))) {

            String linha = reader.readLine(); // ignora o cabecalho
            int numeroLinha = 1;

            while ((linha = reader.readLine()) != null) {
                numeroLinha++;
                if (linha.isBlank()) {
                    continue;
                }
                veiculos.add(converter(linha, numeroLinha));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Erro ao ler o arquivo CSV de veiculos: " + arquivoCsv, e);
        }

        return veiculos;
    }

    private Veiculo converter(String linha, int numeroLinha) {
        String[] campos = linha.split(SEPARADOR, -1);
        if (campos.length != 4) {
            throw new IllegalArgumentException(
                    "Linha %d do CSV invalida (esperado placa,marca,modelo,ano): %s".formatted(numeroLinha, linha));
        }
        try {
            return new Veiculo(campos[0].trim(), campos[1].trim(), campos[2].trim(),
                    Integer.parseInt(campos[3].trim()));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Linha %d do CSV com ano invalido: %s".formatted(numeroLinha, campos[3]), e);
        }
    }
}
