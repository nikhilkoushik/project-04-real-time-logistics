
from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class ShipmentEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"] = "1.0"
    event_id: str = Field(min_length=1)
    event_type: Literal[
        "SHIPMENT_DISPATCHED",
        "SHIPMENT_DELAYED",
        "SHIPMENT_DELIVERED",
    ]
    event_time: datetime
    shipment_id: str = Field(min_length=1)
    purchase_order_id: str = Field(min_length=1)
    supplier_id: str = Field(min_length=1)
    store_id: str = Field(min_length=1)
    item_id: str = Field(min_length=1)
    quantity: int = Field(gt=0)
    expected_delivery_date: date
    revised_delivery_date: date
    delay_days: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_event(self):
        if self.event_time.tzinfo is None:
            raise ValueError("event_time must include a timezone")

        calculated_delay = max(
            0,
            (
                self.revised_delivery_date
                - self.expected_delivery_date
            ).days,
        )

        if self.delay_days != calculated_delay:
            raise ValueError(
                "delay_days must match the delivery-date difference"
            )

        if (
            self.event_type == "SHIPMENT_DELAYED"
            and self.delay_days == 0
        ):
            raise ValueError(
                "SHIPMENT_DELAYED requires a positive delay"
            )

        return self
