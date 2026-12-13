from config.settings import settings
from common.logger import get_logger
from common.constants import TransactionStatus, FraudDecision


logger = get_logger("FoundationTest")


def main():

    logger.info("Testing project foundation")

    # Configuration testing
    assert settings.KAFKA_BOOTSTRAP_SERVERS
    assert settings.EVENTS_PER_SECOND > 0
    assert 0 <= settings.FRAUD_RATE <= 1

    logger.info("Configuration test passed")

    # Constants testing
    assert TransactionStatus.SUCCESS.value == "SUCCESS"
    assert FraudDecision.BLOCK.value == "BLOCK"

    logger.info("Constants test passed")

    # Logging testing
    assert logger.hasHandlers()

    logger.info("Logging test passed")

    logger.info("All foundation tests passed")


if __name__ == "__main__":
    main()