import os

import sqlalchemy as sa
from lamp_py.mssql.mssql_utils import MSSQLManager


def start() -> None:
    """
    Test MSSQL DB Connection
    """
    db = MSSQLManager(host=os.environ["TM_DB_HOST"], port=int(os.environ["TM_DB_PORT"]), verbose=True)
    select_query = sa.text("SELECT * FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE='BASE TABLE';")
    for record in db.select_as_list(select_query):
        print(record)


if __name__ == "__main__":
    start()
