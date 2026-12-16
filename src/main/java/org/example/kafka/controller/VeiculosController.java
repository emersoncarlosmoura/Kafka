package org.example.kafka.controller;

import java.util.List;

import org.example.kafka.model.Veiculo;
import org.example.kafka.service.KafkaProducerService;
import org.example.kafka.service.VeiculoCsvService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

@RestController
@RequestMapping("/veiculos")
public class VeiculosController {

    private final KafkaProducerService producerService;
    private final VeiculoCsvService veiculoCsvService;
    private final JsonMapper jsonMapper;

    public VeiculosController(KafkaProducerService producerService,
                              VeiculoCsvService veiculoCsvService,
                              JsonMapper jsonMapper) {
        this.producerService = producerService;
        this.veiculoCsvService = veiculoCsvService;
        this.jsonMapper = jsonMapper;
    }

    @GetMapping("/enviarVeiculos")
    public List<Veiculo> enviarVeiculos() {
        List<Veiculo> veiculos = veiculoCsvService.lerVeiculos();

        veiculos.forEach(veiculo ->
                producerService.send(veiculo.placa(), jsonMapper.writeValueAsString(veiculo)));

        return veiculos;
    }
}
