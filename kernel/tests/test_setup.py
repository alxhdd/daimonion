"""test connection to Postgres as the admin role and the kernel's namespace setup"""

from daimonion.store.setup import AdminConnection


def test_admin_connection(admin: AdminConnection) -> None:
    with admin.connect() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT current_database()")
        row = cursor.fetchone()
        assert row is not None
        assert row[0] == "daimonion"
