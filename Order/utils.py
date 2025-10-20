import json
import random
from typing import List
from faker import Faker
from datetime import datetime
fake = Faker()


def digest_event(event):
    """Takes in an event and returns subject, stream and actual data"""
    subject = event.get("subject", None)
    stream = "ORDERS"
    return subject, stream, json.dumps(event)




def create_dummy_event(subject):
    """This creates a dummy event based on subject
    {
    "specVersion": 1.0,
    "type": "erp.BillingEvent.v1",
    "source": "advantage.billing",
    "id": "some-guid-from-the-origin-system",
    "time": "time event was created",
    "datacontenttype": "application/json",
    "traceparent": "jfhajsfljsdjfdfs",
    "data" : {
        "billingId": "2121212",
        "orderNumber": "0RD32323"
    }
}
    """
    match subject:
        case "order.created":
            data = {
                "specVersion": 1.0,
                "type": f"{subject}.v1",
                "source": "OrderService",
                "subject": subject,
                "id": fake.uuid4(),
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "data": {
                    "OrderId": fake.uuid4(),
                    "orderNumber": fake.uuid4(),
                    "orderDescription": fake.sentence(),
                    "orderAddress": fake.address()
                }
            }
            return data
        case "order.updated":
            data = {
                "specVersion": 1.0,
                "type": f"{subject}.v1",
                "source": "OrderService",
                "subject": subject,
                "id": fake.uuid4(),
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "data": {
                    "OrderId": fake.uuid4(),
                    "orderDescription": fake.sentence(),
                    "orderAddress": fake.address()
                }
            }
            return data
        case "order.deleted":
            data = {
                "specVersion": 1.0,
                "type": f"{subject}.v1",
                "source": "OrderService",
                "subject": subject,
                "id": fake.uuid4(),
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "data": {
                    "OrderId": fake.uuid4(),
                }
            }
            return data
        

def producer_gen(subjects: List, limit: int = 1000):
    """Generate limit event switching between the given subjects"""
    for _ in range(limit):
        sub = random.choice(subjects)
        yield create_dummy_event(sub)