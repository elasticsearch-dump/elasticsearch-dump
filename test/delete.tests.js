const fs = require('fs')
const { spawn } = require('child_process')
const http = require('http')
const os = require('os')
const path = require('path')
const should = require('should')
const Elasticdump = require(path.join(__dirname, '..', 'elasticdump.js'))

const IDS = ['1', '2', '3', '4', '5']

describe('--delete', () => {
  let server, version, indexes, seqNo, searches, deleteUrls, onBulk, onDelete, readDelay, pages, errors, dir
  const consoleError = console.error

  const put = (index, id, source) => {
    indexes[index] = indexes[index] || new Map()
    indexes[index].set(id, { _source: source, _seq_no: seqNo++, _primary_term: 1, _version: (indexes[index].get(id)?._version || 0) + 1 })
  }
  const toPages = (index, size, withVersion, withSeqNo) => {
    const hits = [...indexes[index]].map(([_id, { _source, _version, _seq_no: _seqNo, _primary_term: _primaryTerm }]) => ({
      _index: index,
      _id,
      _routing: `r${_id}`,
      _source,
      ...(withVersion && { _version }),
      ...(withSeqNo && { _seq_no: _seqNo, _primary_term: _primaryTerm })
    }))
    const pages = []
    while (hits.length > 0) { pages.push(hits.splice(0, size)) }
    return pages
  }
  const ids = index => [...(indexes[index] || new Map()).keys()].sort()

  // a small Elasticsearch: search and scroll read a snapshot, `moved` only takes booleans
  beforeEach(done => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'elasticdump-delete-'))
    version = '8.17.0'
    indexes = {}
    seqNo = 0
    searches = []
    deleteUrls = []
    onBulk = () => {}
    onDelete = () => {}
    readDelay = 0
    pages = []
    errors = []
    console.error = message => errors.push(message)
    IDS.forEach(id => put('source', id, { test: true }))
    server = http.createServer((req, res) => {
      let body = ''
      req.on('data', chunk => { body += chunk })
      req.on('end', () => {
        const url = new URL(req.url, 'http://localhost')
        const answer = (json, status = 200) => {
          res.writeHead(status, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify(json))
        }
        const [, index, , id] = url.pathname.split('/')

        if (url.pathname === '/') { return answer({ version: { number: version } }) }
        if (url.pathname.endsWith('/_refresh')) { return answer({}) }

        if (req.method === 'DELETE') {
          deleteUrls.push(req.url)
          const refusal = onDelete()
          if (refusal) { return answer({ error: { type: refusal } }, 403) }
          const doc = indexes[index].get(id)
          const asked = url.searchParams.get(version.startsWith('6') ? 'version' : 'if_seq_no')
          if (!doc) { return answer({}, asked === null ? 404 : 409) }
          // Elasticsearch takes -2 as no condition
          const isRead = asked === null || asked === '-2' || asked === String(version.startsWith('6') ? doc._version : doc._seq_no)
          if (isRead) { indexes[index].delete(id) }
          return answer({}, isRead ? 200 : 409)
        }

        if (url.pathname.endsWith('/_bulk')) {
          const lines = body.trim().split('\n').map(line => JSON.parse(line))
          const items = []
          for (let i = 0; i < lines.length; i += 2) {
            const { _index, _id, version, version_type: versionType } = lines[i].index
            const taken = typeof lines[i + 1].test === 'boolean'
            if (taken) {
              put(_index, _id, lines[i + 1])
              if (versionType) { indexes[_index].get(_id)._version = version }
            }
            items.push({ index: { _index, _id, status: taken ? 201 : 400 } })
          }
          // slower than the reads, so that later pages are read before the first write ends
          return setTimeout(() => {
            const status = onBulk(items) || 200
            answer({ items }, status)
          }, 20)
        }

        if (url.pathname.endsWith('/_mapping')) { return answer({ source: { mappings: {} } }) }

        if (!url.pathname.endsWith('/scroll')) {
          const search = JSON.parse(body)
          searches.push(search)
          const isAsked = option => search[option] || url.searchParams.get(option)
          pages = toPages(index, search.size, isAsked('version'), isAsked('seq_no_primary_term'))
        }
        const hits = pages.shift() || []
        setTimeout(() => answer({ _scroll_id: 'scroll', hits: { total: { value: 5, relation: 'eq' }, hits } }), readDelay)
      })
    }).listen(0, '127.0.0.1', done)
  })

  afterEach(done => {
    console.error = consoleError
    fs.rmSync(dir, { recursive: true })
    server.close(done)
  })

  const dump = (options, callback) => {
    const host = `http://127.0.0.1:${server.address().port}`
    const dumper = new Elasticdump({
      input: `${host}/source`,
      output: `${host}/moved`,
      type: 'data',
      delete: true,
      limit: 2,
      offset: 0,
      size: -1,
      scrollTime: '1m',
      'ignore-es-write-errors': true,
      toLog: false,
      ...options
    })
    dumper.on('error', () => {})
    dumper.dump(callback)
    return dumper
  }

  const refuse = id => { indexes.source.get(id)._source.test = 0.5 }

  ;['8.17.0', '6.8.0'].forEach(number => {
    it(`moves every document (Elasticsearch ${number})`, done => {
      version = number
      dump({}, (err, writes) => {
        should(err).be.null()
        writes.should.equal(5)
        ids('moved').should.eql(IDS)
        ids('source').should.be.empty()
        done()
      })
    })
  })

  it('keeps the documents when the mapping of the output does not fit', done => {
    IDS.forEach(refuse)
    dump({}, err => {
      should(err).be.null()
      ids('moved').should.be.empty()
      ids('source').should.eql(IDS)
      done()
    })
  }).timeout(5000)

  it('keeps a batch when the output refused one of its documents', done => {
    refuse('4')
    dump({}, err => {
      should(err).be.null()
      ids('moved').should.eql(['1', '2', '3', '5'])
      ids('source').should.eql(['3', '4'])
      done()
    })
  })

  ;[1, 3].forEach(concurrency => {
    it(`deletes only what was written before a failure (concurrency ${concurrency})`, done => {
      onBulk = items => items.some(({ index }) => index._id === '3') ? 400 : 200
      const failed = indexes.source.get('3')
      dump({ concurrency }, err => {
        should(err).be.an.Error()
        ids('source').should.containEql('3')
        ids('source').should.containEql('4')
        indexes.source.get('3').should.equal(failed)
        done()
      })
    })
  })

  it('keeps the batches that failed with --ignore-errors', done => {
    onBulk = items => items.some(({ index }) => index._id === '3') ? 400 : 200
    dump({ 'ignore-errors': true }, err => {
      should(err).be.null()
      ids('source').should.eql(['3', '4'])
      errors.should.eql(['kept 2 documents: writing their batch failed'])
      done()
    })
  })

  it('keeps the documents skipped by --offset', done => {
    dump({ offset: 1 }, err => {
      should(err).be.null()
      ids('source').should.containEql('1')
      ids('source').concat(ids('moved')).sort().should.eql(IDS)
      done()
    })
  })

  it('deletes the original document when a transform changes the id', done => {
    dump({ transform: 'doc._id = "x" + doc._id; delete doc._routing', 'delete-with-routing': true }, err => {
      should(err).be.null()
      ids('moved').should.eql(['x1', 'x2', 'x3', 'x4', 'x5'])
      ids('source').should.be.empty()
      deleteUrls.sort()[0].should.startWith('/source/_doc/1?routing=r1')
      done()
    })
  })

  it('keeps a document that changes after it was read', done => {
    onBulk = () => {
      onBulk = () => {}
      put('source', '5', { test: false })
    }
    dump({}, err => {
      should(err).be.null()
      ids('source').should.eql(['5'])
      errors.should.eql(['kept 1 documents: they were changed or deleted after they were read, or they need --delete-with-routing'])
      indexes.source.get('5')._source.should.eql({ test: false })
      done()
    })
  })

  it('keeps documents that are written back to the same index', done => {
    const input = `http://127.0.0.1:${server.address().port}/source`
    dump({ output: input, transform: 'doc._source.test = false' }, err => {
      should(err).be.null()
      ids('source').should.eql(IDS)
      indexes.source.get('1')._source.should.eql({ test: false })
      done()
    })
  })

  // an index without sequence numbers (Elasticsearch 9.4+), and a dump that goes on with a scroll id
  ;['the index has no sequence numbers', '--scrollId is used'].forEach(name => {
    const prepare = () => {
      if (name.startsWith('--')) {
        pages = toPages('source', 2)
        return { scrollId: 'scroll' }
      }
      indexes.source.forEach(doc => Object.assign(doc, { _seq_no: -2, _primary_term: 0 }))
    }

    it(`keeps documents that are written back to the same index when ${name}`, done => {
      const output = `http://127.0.0.1:${server.address().port}/source`
      dump({ output, transform: 'doc._source.test = false', ...prepare() }, err => {
        should(err).be.null()
        ids('source').should.eql(IDS)
        indexes.source.get('1')._source.should.eql({ test: false })
        errors.should.eql(['kept 5 documents: they have no usable version to check for changes'])
        done()
      })
    })

    it(`deletes the documents after a dump to a file when ${name}`, done => {
      dump({ output: path.join(dir, 'out.json'), ...prepare() }, err => {
        should(err).be.null()
        ids('source').should.be.empty()
        done()
      })
    })
  })

  ;[
    ['force', 'source', IDS],
    ['external_gte', 'source', IDS],
    ['external', 'moved', []]
  ].forEach(([versionType, index, left]) => {
    it(`checks the version with --versionType=${versionType} before Elasticsearch 7`, done => {
      version = '6.8.0'
      const output = `http://127.0.0.1:${server.address().port}/${index}`
      dump({ output, versionType, handleVersion: true, searchBody: { version: true } }, err => {
        should(err).be.null()
        ids(index).should.eql(IDS)
        ids('source').should.eql(left)
        done()
      })
    })
  })

  it('tells how many documents were kept when the deletes are interrupted', done => {
    let output = ''
    const child = spawn(process.execPath, [
      path.join(__dirname, '..', 'bin', 'elasticdump'),
      `--input=http://127.0.0.1:${server.address().port}/source`,
      `--output=${path.join(dir, 'out.json')}`,
      '--delete',
      '--limit=1'
    ])
    onDelete = () => {
      onDelete = () => {}
      child.kill('SIGINT')
    }
    child.stderr.on('data', chunk => { output += chunk })
    child.on('close', () => {
      const left = ids('source').length
      left.should.be.above(0)
      output.should.containEql(`kept ${left} documents: the dump was interrupted`)
      done()
    })
  })

  it('tells how many documents were not deleted', done => {
    onDelete = () => 'cluster_block_exception'
    dump({}, err => {
      should(err).be.null()
      ids('source').should.eql(IDS)
      errors.should.eql(['kept 5 documents: the delete failed, status 403 cluster_block_exception'])
      done()
    })
  })

  it('does not mind a document that is already deleted', done => {
    pages = toPages('source', 2)
    indexes.source.delete('1')
    dump({ output: path.join(dir, 'out.json'), scrollId: 'scroll' }, err => {
      should(err).be.null()
      ids('source').should.be.empty()
      errors.should.be.empty()
      done()
    })
  })

  ;['input-params', 'params'].forEach(option => {
    it(`writes the version of a document when --${option} asks for it`, done => {
      version = '6.8.0'
      const output = path.join(dir, 'out.json')
      dump({ output, [option]: { version: 'true' } }, err => {
        should(err).be.null()
        fs.readFileSync(output, 'utf8').match(/"_version"/g).length.should.equal(5)
        done()
      })
    })
  })

  ;[
    ['a file', 'out.json', {}],
    ['a compressed file', 'out.json.gz', { fsCompress: true }],
    ['a split file', 'out.json', { maxRows: 2, fileSize: -1 }],
    ['csv', 'csv://out.csv', { csvFirstRowAsHeaders: true, csvWriteHeaders: true }]
  ].forEach(([name, file, options]) => {
    it(`deletes the documents when ${name} is complete`, done => {
      const output = file.startsWith('csv://') ? `csv://${path.join(dir, file.slice(6))}` : path.join(dir, file)
      const dumper = dump({ output, ...options }, err => {
        should(err).be.null()
        fs.readdirSync(dir).length.should.equal(options.maxRows ? 3 : 1)
        ids('source').should.be.empty()
        done()
      })
      const set = dumper.set
      dumper.set = (data, ...args) => {
        ids('source').should.eql(IDS)
        return set(data, ...args)
      }
    })
  })

  // the first parts are complete long before the last one with a slow input
  ;[
    ['deletes the documents when a split S3 upload is complete', null, []],
    ['keeps the documents when an S3 upload is refused at its end', new Error('AccessDenied'), IDS]
  ].forEach(([name, uploadError, left]) => {
    it(name, done => {
      readDelay = 50
      const uploaded = []
      const options = { output: 's3://bucket/out.json', fileSize: -1, maxRows: uploadError ? -1 : 2 }
      const dumper = dump(options, err => {
        should(err === null).equal(uploadError === null)
        uploaded.join('').match(/"_id"/g).length.should.equal(5)
        ids('source').should.eql(left)
        done()
      })
      dumper.output._s3 = {
        createMultipartUpload: (params, cb) => setImmediate(cb, null, { UploadId: '1' }),
        uploadPart: ({ Body }, cb) => {
          uploaded.push(Body.toString())
          setImmediate(cb, null, { ETag: '1' })
        },
        completeMultipartUpload: (params, cb) => setImmediate(cb, uploadError, {})
      }
    })
  })

  it('keeps the documents when the output fails at the end', done => {
    const dumper = dump({ output: path.join(dir, 'out.json') }, err => {
      should(err).be.an.Error()
      ids('source').should.eql(IDS)
      done()
    })
    const set = dumper.set
    dumper.set = async (data, ...args) => {
      if (data.length === 0) { throw new Error('upload failed') }
      return set(data, ...args)
    }
  })

  it('writes the version of a document only when the search asks for it', done => {
    const output = path.join(dir, 'out.json')
    dump({ output }, err => {
      should(err).be.null()
      searches[0].seq_no_primary_term.should.equal(true)
      fs.readFileSync(output, 'utf8').should.not.containEql('_seq_no')
      IDS.forEach(id => put('source', id, {}))
      dump({ output, overwrite: true, searchBody: { seq_no_primary_term: true } }, err => {
        should(err).be.null()
        fs.readFileSync(output, 'utf8').should.containEql('_seq_no')
        done()
      })
    })
  })

  it('deletes nothing when only the mapping is dumped', done => {
    dump({ type: 'mapping', output: path.join(dir, 'out.json') }, err => {
      should(err).be.null()
      deleteUrls.should.be.empty()
      done()
    })
  })
})
