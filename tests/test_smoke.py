from src.schema import Task

def test_task_schema():
    t = Task(bill_id="H.R.1", question_id=3)
    assert t.bill_id == "H.R.1"
    assert t.question_id == 3
