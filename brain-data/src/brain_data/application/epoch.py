"""Гейт исторического вычисления по epoch (application, CH-008).

INV-DATA-004: любое историческое вычисление ДОЛЖНО ссылаться на конкретный
epoch (историческое вычисление пинит версию). Вычисление без epoch отвергается
явным ``epoch.missing`` — молчаливой подстановки «сейчас» не существует
(спек-дельта CH-008, Requirement «Историческое вычисление ссылается на epoch»).
"""

from typing import TYPE_CHECKING

from brain_fabric.domain.fault import raise_fault

if TYPE_CHECKING:
    from brain_data.domain.epoch import EnterpriseEpoch


def require_epoch(epoch: EnterpriseEpoch | None) -> EnterpriseEpoch:
    """Возвращает epoch или отвергает историческое вычисление без него.

    INV-DATA-004: историческое вычисление пинит версию — оно обязано ссылаться
    на конкретный epoch. Отсутствие epoch — явный отказ, а не подстановка
    текущего момента.

    Args:
        epoch: epoch, на который ссылается вычисление, либо ``None``.

    Returns:
        Переданный epoch, если он есть.

    Raises:
        FaultError: ``epoch.missing`` — историческое вычисление без epoch.
    """
    if epoch is None:
        raise_fault(
            "epoch.missing",
            "историческое вычисление без epoch отвергнуто (INV-DATA-004)",
        )
    return epoch
