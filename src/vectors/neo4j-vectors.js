import neo4j from 'neo4j-driver';
import { SECRET_KEYS, readSecret } from '../endpoints/secrets.js';
import { getTransformersVector, getTransformersBatchVector } from './embedding.js';

let driver;

async function getDriver(directories) {
    if (driver) {
        return driver;
    }

    const uri = readSecret(directories, SECRET_KEYS.NEO4J_URI);
    const user = readSecret(directories, SECRET_KEYS.NEO4J_USER);
    const password = readSecret(directories, SECRET_KEYS.NEO4J_PASSWORD);

    if (!uri || !user || !password) {
        throw new Error('Neo4j credentials not set');
    }

    driver = neo4j.driver(uri, neo4j.auth.basic(user, password));
    return driver;
}

export async function getNeo4jVector(text, source, directories) {
    return getTransformersVector(text);
}

export async function getNeo4jBatchVector(texts, source, directories) {
    return getTransformersBatchVector(texts);
}

export async function createNeo4jIndex(directories, collectionId, source, sourceSettings) {
    const driver = await getDriver(directories);
    const session = driver.session();
    try {
        const indexName = `${collectionId}_index`;
        const indexExistsResult = await session.run(
            'SHOW INDEXES WHERE name = $indexName',
            { indexName }
        );

        if (indexExistsResult.records.length === 0) {
            await session.run(
                `CREATE VECTOR INDEX ${indexName} IF NOT EXISTS FOR (c:Chunk) ON (c.embedding) OPTIONS { indexConfig: { \`vector.dimensions\`: 1536, \`vector.similarity_function\`: 'cosine' } }`
            );
        }
    } finally {
        await session.close();
    }
}

export async function insertNeo4jVectorItems(directories, collectionId, source, sourceSettings, items) {
    const driver = await getDriver(directories);
    const session = driver.session();
    try {
        const vectors = await getNeo4jBatchVector(items.map(item => item.text), source, directories);
        const itemsWithVectors = items.map((item, i) => ({
            ...item,
            embedding: vectors[i],
        }));

        await session.run(
            `
            UNWIND $items as item
            CREATE (c:Chunk)
            SET c += item, c.collectionId = $collectionId
            `,
            { items: itemsWithVectors, collectionId }
        );
    } finally {
        await session.close();
    }
}

export async function getNeo4jSavedHashes(directories, collectionId, source, sourceSettings) {
    const driver = await getDriver(directories);
    const session = driver.session();
    try {
        const result = await session.run(
            'MATCH (c:Chunk {collectionId: $collectionId}) RETURN c.hash as hash',
            { collectionId }
        );
        return result.records.map(record => record.get('hash'));
    } finally {
        await session.close();
    }
}

export async function deleteNeo4jVectorItems(directories, collectionId, source, sourceSettings, hashes) {
    const driver = await getDriver(directories);
    const session = driver.session();
    try {
        await session.run(
            `
            MATCH (c:Chunk {collectionId: $collectionId})
            WHERE c.hash IN $hashes
            DETACH DELETE c
            `,
            { collectionId, hashes }
        );
    } finally {
        await session.close();
    }
}

export async function queryNeo4jCollection(directories, collectionId, source, sourceSettings, searchText, topK, threshold) {
    const driver = await getDriver(directories);
    const session = driver.session();
    try {
        const vector = await getNeo4jVector(searchText, source, directories);
        const indexName = `${collectionId}_index`;

        const result = await session.run(
            `
            CALL db.index.vector.queryNodes($indexName, $topK, $vector)
            YIELD node, score
            WHERE score >= $threshold
            RETURN node.hash as hash, node { .text, .index } as metadata
            `,
            { indexName, topK, vector, threshold }
        );

        const metadata = result.records.map(record => record.get('metadata'));
        const hashes = result.records.map(record => record.get('hash'));

        return { metadata, hashes };
    } finally {
        await session.close();
    }
}
