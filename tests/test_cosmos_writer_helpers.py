from insurance_etl.cosmos.writer import _chunks


def test_chunks_preserve_all_documents() -> None:
    documents = [{"id": str(value)} for value in range(5)]

    assert list(_chunks(documents, 2)) == [
        documents[0:2],
        documents[2:4],
        documents[4:5],
    ]
