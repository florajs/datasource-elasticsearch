'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const createSearchConfig = require('../../lib/create-search-config');

describe('create-search-config', () => {
    const floraRequest = { esindex: 'fund', attributes: ['_id'] };

    describe('limit', () => {
        it('should handle numerical limit', () => {
            const search = createSearchConfig({ ...floraRequest, limit: 10 });

            assert.ok(Object.hasOwn(search.body, 'size'));
            assert.equal(search.body.size, 10);
        });

        it('should throw an error for unlimited limit', () => {
            assert.throws(() => createSearchConfig({ ...floraRequest, limit: 'unlimited' }), {
                name: 'RequestError',
                message: '"limit" must not exceed 10000'
            });
        });

        it('should throw an error if limit exceeds 10000', () => {
            assert.throws(() => createSearchConfig({ ...floraRequest, limit: 10001 }), {
                name: 'RequestError',
                message: '"limit" must not exceed 10000'
            });
        });

        it('should allow a limit of exactly 10000', () => {
            const search = createSearchConfig({ ...floraRequest, limit: 10000 });

            assert.ok(Object.hasOwn(search.body, 'size'));
            assert.equal(search.body.size, 10000);
        });

        it('should throw an error if page and limit exceed 10000 results', () => {
            assert.throws(() => createSearchConfig({ ...floraRequest, limit: 5, page: 2001 }), {
                name: 'RequestError',
                message: '"page" and "limit" must not exceed 10000 results'
            });
        });

        it('should allow the last page within 10000 results', () => {
            const search = createSearchConfig({ ...floraRequest, limit: 5, page: 2000 });

            assert.equal(search.body.from, 9995);
        });
    });

    it('should handle page', () => {
        const search = createSearchConfig({ ...floraRequest, limit: 10, page: 2 });

        assert.ok(Object.hasOwn(search.body, 'from'));
        assert.equal(search.body.from, 10);
    });

    describe('search', () => {
        it('should throw an error when "boost" is not configured', () => {
            assert.throws(() => createSearchConfig({ ...floraRequest, search: 'foo' }), {
                name: 'ImplementationError',
                message: '"boost" query option is required for full-text search'
            });
        });

        it('should handle search boost query option', () => {
            const boost = ['name^5', 'seoDescription^4', 'interests.value'];
            const { body } = createSearchConfig({
                ...floraRequest,
                search: 'foo',
                queryOptions: { boost }
            });

            assert.ok(Object.hasOwn(body.query, 'multi_match'));
            assert.deepEqual(body.query.multi_match, {
                type: 'phrase_prefix',
                query: 'foo',
                fields: boost
            });
        });

        it('should handle search field_value_factor query option', () => {
            const boost = ['name'];
            const field_value_factor = { field: 'searchPriority', modifier: 'log1p' };
            const { body } = createSearchConfig({
                ...floraRequest,
                search: 'foo',
                queryOptions: { boost, field_value_factor }
            });

            assert.ok(Object.hasOwn(body.query, 'function_score'));
            assert.deepEqual(body.query.function_score, {
                query: {
                    multi_match: {
                        type: 'phrase_prefix',
                        query: 'foo',
                        fields: boost
                    }
                },
                field_value_factor
            });
        });
    });

    it('should handle request specific Elasticsearch queries', () => {
        const elasticsearchQuery = {
            function_score: {
                functions: [
                    {
                        field_value_factor: {
                            field: 'assetClass.fulltextBoost',
                            missing: 0
                        },
                        weight: 12
                    }
                ]
            },
            boost_mode: 'multiply'
        };
        const { body } = createSearchConfig({ ...floraRequest, elasticsearchQuery });

        assert.deepEqual(body.query, elasticsearchQuery);
    });

    describe('order', () => {
        it('should handle single order criteria', () => {
            const { body } = createSearchConfig({
                ...floraRequest,
                order: [{ attribute: 'name', direction: 'asc' }]
            });

            assert.ok(Object.hasOwn(body, 'sort'));
            assert.deepEqual(body.sort, [{ name: 'asc' }, '_score']);
        });

        it('should handle multiple order criterias', () => {
            const { body } = createSearchConfig({
                ...floraRequest,
                order: [
                    { attribute: 'name', direction: 'asc' },
                    { attribute: 'performance', direction: 'desc' }
                ]
            });

            assert.ok(Object.hasOwn(body, 'sort'));
            assert.deepEqual(body.sort, [{ name: 'asc' }, { performance: 'desc' }, '_score']);
        });
    });

    it('should combine request specific Elasticsearch queries with filters', () => {
        const elasticsearchQuery = {
            function_score: {
                functions: [
                    {
                        field_value_factor: {
                            field: 'assetClass.fulltextBoost',
                            missing: 0
                        },
                        weight: 12
                    }
                ]
            },
            boost_mode: 'multiply'
        };
        const { body } = createSearchConfig({
            ...floraRequest,
            filter: [
                [
                    {
                        attribute: '_id',
                        operator: 'equal',
                        value: '119315'
                    }
                ]
            ],
            elasticsearchQuery
        });

        assert.deepEqual(body.query, {
            bool: {
                must: [
                    {
                        ids: {
                            values: ['119315']
                        }
                    },
                    elasticsearchQuery
                ]
            }
        });
    });

    describe('filter', () => {
        describe('equal', () => {
            it('should use ids filter for retrieve by id', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: '_id',
                                operator: 'equal',
                                value: '119315'
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    ids: {
                        values: ['119315']
                    }
                });
            });

            it('should not nest id arrays for retrieve by multiple ids', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: '_id',
                                operator: 'equal',
                                value: ['133962', '133963']
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    ids: {
                        values: ['133962', '133963']
                    }
                });
            });

            it('should search for single attribute value', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: 'attr',
                                operator: 'equal',
                                value: 'foo'
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    term: {
                        attr: 'foo'
                    }
                });
            });

            it('should search for multiple attribute values', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: 'attr',
                                operator: 'equal',
                                value: ['foo', 'bar']
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    terms: {
                        attr: ['foo', 'bar']
                    }
                });
            });

            it('should correctly intersect ids filters', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: '_id',
                                operator: 'equal',
                                valueFromSubFilter: 0,
                                value: ['1', '2']
                            },
                            {
                                attribute: '_id',
                                operator: 'equal',
                                value: '2'
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    ids: {
                        values: ['2']
                    }
                });
            });
        });

        describe('notEqual', () => {
            it('should exclude a single attribute value', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: 'attr',
                                operator: 'notEqual',
                                value: 'foo'
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    bool: {
                        must_not: [{ term: { attr: 'foo' } }]
                    }
                });
            });

            it('should exclude multiple attribute values', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: 'attr',
                                operator: 'notEqual',
                                value: ['foo', 'bar']
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    bool: {
                        must_not: [{ terms: { attr: ['foo', 'bar'] } }]
                    }
                });
            });

            it('should use ids filter to exclude ids', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: '_id',
                                operator: 'notEqual',
                                value: '119315'
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    bool: {
                        must_not: [{ ids: { values: ['119315'] } }]
                    }
                });
            });

            it('should combine multiple notEqual filters on the same attribute', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: 'attr',
                                operator: 'notEqual',
                                value: 'foo'
                            },
                            {
                                attribute: 'attr',
                                operator: 'notEqual',
                                value: 'bar'
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    bool: {
                        must_not: [{ term: { attr: 'foo' } }, { term: { attr: 'bar' } }]
                    }
                });
            });

            it('should combine notEqual with other filters on the same attribute', () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: 'attr',
                                operator: 'notEqual',
                                value: 1337
                            },
                            {
                                attribute: 'attr',
                                operator: 'equal',
                                value: [1337, 4711]
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    bool: {
                        must: [{ terms: { attr: [1337, 4711] } }, { bool: { must_not: [{ term: { attr: 1337 } }] } }]
                    }
                });
            });
        });

        Object.entries({
            greater: 'gt',
            greaterOrEqual: 'gte',
            less: 'lt',
            lessOrEqual: 'lte'
        }).forEach(([operator, elasticSearchFilterAttr]) => {
            it(`should handle ${operator} filter`, () => {
                const { body } = createSearchConfig({
                    ...floraRequest,
                    filter: [
                        [
                            {
                                attribute: 'attr',
                                operator,
                                value: 1337
                            }
                        ]
                    ]
                });

                assert.ok(Object.hasOwn(body, 'query'));
                assert.deepEqual(body.query, {
                    range: {
                        attr: {
                            [elasticSearchFilterAttr]: 1337
                        }
                    }
                });
            });
        });

        it('should merge multiple range operators on the same attribute', () => {
            const { body } = createSearchConfig({
                ...floraRequest,
                filter: [
                    [
                        {
                            attribute: 'attr',
                            operator: 'greater',
                            value: 1
                        },
                        {
                            attribute: 'attr',
                            operator: 'less',
                            value: 10
                        }
                    ]
                ]
            });

            assert.ok(Object.hasOwn(body, 'query'));
            assert.deepEqual(body.query, {
                range: {
                    attr: { gt: 1, lt: 10 }
                }
            });
        });

        it('should handle "and" filters', () => {
            const { body } = createSearchConfig({
                ...floraRequest,
                filter: [
                    [
                        {
                            attribute: '_id',
                            operator: 'equal',
                            value: ['133962', '133963']
                        },
                        {
                            attribute: 'attr',
                            operator: 'lessOrEqual',
                            value: 1
                        }
                    ]
                ]
            });

            assert.ok(Object.hasOwn(body, 'query'));
            assert.deepEqual(body.query, {
                bool: {
                    must: [{ ids: { values: ['133962', '133963'] } }, { range: { attr: { lte: 1 } } }]
                }
            });
        });

        it('should handle "or" filters', () => {
            const { body } = createSearchConfig({
                ...floraRequest,
                filter: [
                    [
                        {
                            attribute: '_id',
                            operator: 'equal',
                            value: ['133962', '133963']
                        },
                        {
                            attribute: 'attr',
                            operator: 'lessOrEqual',
                            value: 1
                        }
                    ],
                    [
                        {
                            attribute: '_id',
                            operator: 'equal',
                            value: ['133964', '133965']
                        },
                        {
                            attribute: 'attr1',
                            operator: 'greater',
                            value: 1
                        }
                    ]
                ]
            });

            assert.ok(Object.hasOwn(body, 'query'));
            assert.deepEqual(body.query, {
                bool: {
                    should: [
                        {
                            bool: {
                                must: [{ ids: { values: ['133962', '133963'] } }, { range: { attr: { lte: 1 } } }]
                            }
                        },
                        {
                            bool: {
                                must: [{ ids: { values: ['133964', '133965'] } }, { range: { attr1: { gt: 1 } } }]
                            }
                        }
                    ]
                }
            });
        });

        it('should throw an error for unsupported Flora operators', () => {
            assert.throws(
                () => {
                    createSearchConfig({
                        ...floraRequest,
                        filter: [
                            [
                                {
                                    attribute: 'attr',
                                    operator: 'between',
                                    value: [1, 3]
                                }
                            ]
                        ]
                    });
                },
                {
                    name: 'ImplementationError',
                    message: `Operator "between" not implemented`
                }
            );
        });
    });

    it('should request required fields only', () => {
        const search = createSearchConfig({ ...floraRequest, attributes: ['_id', 'assetClass.id'] });

        assert.ok(Object.hasOwn(search, '_source'));
        assert.deepEqual(search._source, ['_id', 'assetClass.*']);
    });
});
