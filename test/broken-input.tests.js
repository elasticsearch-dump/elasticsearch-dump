const fs = require('fs')
const os = require('os')
const path = require('path')
const should = require('should')
const Elasticdump = require(path.join(__dirname, '..', 'elasticdump.js'))

describe('broken input files', () => {
  let dir, written

  beforeEach(() => {
    written = []
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'elasticdump-'))
  })

  afterEach(() => { fs.rmSync(dir, { recursive: true }) })

  const dump = (content, options, callback) => {
    const file = path.join(dir, 'input')
    fs.writeFileSync(file, content)
    const dumper = new Elasticdump({
      input: (options.csvDelimiter ? 'csv://' : '') + file, output: '/dev/null', overwrite: true, type: 'data', limit: 2, offset: 0, toLog: false, ...options
    })
    dumper.output.set = (data, limit, offset, cb) => {
      written.push(...data)
      cb(null, data.length)
    }
    dumper.on('error', () => {})
    dumper.dump(callback)
  }

  const lines = count => Array(count).fill().map((_, i) => `{"_id":"${i}","_source":{}}\n`).join('')

  // 4 documents end exactly at the end of a batch
  for (const count of [0, 1, 4, 5]) {
    it(`stops with an error when the file is cut after ${count} documents`, done => {
      dump(lines(count) + '{"_id":"x","_sou', {}, err => {
        should(err).be.an.Error()
        done()
      })
    })

    it(`stops with an error when there is invalid JSON after ${count} documents`, done => {
      dump(lines(count) + '{"_id":@}\n' + lines(3), {}, err => {
        should(err).be.an.Error()
        done()
      })
    })

    if (count === 0) continue

    it(`reads a complete file with ${count} documents`, done => {
      dump(lines(count), {}, err => {
        should(err).be.null()
        written.should.have.length(count)
        done()
      })
    })
  }

  it('stops with an error when a CSV file has a quote that is never closed', done => {
    dump('a,b\n1,2\n3,"4\n5,6\n', { csvDelimiter: ',', csvQuoteChar: '"', csvEscapeChar: '"', csvFirstRowAsHeaders: true }, err => {
      should(err).be.an.Error()
      done()
    })
  })
})
