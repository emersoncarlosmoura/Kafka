package org.example.kafka.exception;

/**
 * Veiculo reprovado em uma regra de validacao. Nao adianta reprocessar,
 * por isso o @RetryableTopic do consumer envia a mensagem direto para o DLT (sem retry).
 */
public class VeiculoInvalidoException extends RuntimeException {

    public VeiculoInvalidoException(String message) {
        super(message);
    }
}
