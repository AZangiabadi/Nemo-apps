GOLD_DEPOSITION_TYPE = "gold_deposition"
GOLD_DEPOSITION_LABEL = "Consumables (Au deposition)"


def charge_type_label(charge_type: object) -> object:
    if charge_type == GOLD_DEPOSITION_TYPE:
        return GOLD_DEPOSITION_LABEL
    return charge_type
