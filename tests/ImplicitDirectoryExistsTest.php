<?php

declare(strict_types=1);

namespace Zing\Flysystem\Tos\Tests;

use Tos\Model\ListedCommonPrefix;
use Tos\Model\ListedObject;
use Tos\Model\ListObjectsInput;
use Tos\Model\ListObjectsOutput;
use Tos\TosClient;
use Zing\Flysystem\Tos\TosAdapter;

/**
 * Reproduction tests for implicit directory misdetection.
 *
 * A directory can exist only through keys beneath it. In that case a delimiter
 * listing returns no Contents entry and exposes the directory in CommonPrefixes.
 * These tests also guard the explicit directory-marker and empty-directory cases.
 *
 * testImplicitDirectoryExists() is expected to fail until directoryExists() checks
 * both objects and common prefixes.
 *
 * @internal
 */
final class ImplicitDirectoryExistsTest extends TestCase
{
    /**
     * @var \Mockery\MockInterface&\Tos\TosClient
     */
    private $client;

    private TosAdapter $tosAdapter;

    protected function setUp(): void
    {
        parent::setUp();

        $this->client = \Mockery::mock(TosClient::class);
        $this->tosAdapter = new TosAdapter($this->client, 'test');
    }

    public function testImplicitDirectoryExists(): void
    {
        // Only a child prefix exists; there is no directory marker in the object list.
        $this->expectListPage($this->page([], [new ListedCommonPrefix('dir/sub/')]));

        $this->assertTrue($this->tosAdapter->directoryExists('dir'));
    }

    public function testExplicitDirectoryMarkerExists(): void
    {
        $this->expectListPage($this->page([new ListedObject('dir/')], []));

        $this->assertTrue($this->tosAdapter->directoryExists('dir'));
    }

    public function testEmptyDirectoryDoesNotExist(): void
    {
        $this->expectListPage($this->page([], []));

        $this->assertFalse($this->tosAdapter->directoryExists('dir'));
    }

    /**
     * @param list<\Tos\Model\ListedObject> $objects
     * @param list<\Tos\Model\ListedCommonPrefix> $prefixes
     */
    private function page(array $objects, array $prefixes): ListObjectsOutput
    {
        $page = \Mockery::mock(ListObjectsOutput::class);
        $page->shouldReceive('getNextMarker')->andReturn('');
        $page->shouldReceive('getContents')->andReturn($objects);
        $page->shouldReceive('getCommonPrefixes')->andReturn($prefixes);

        return $page;
    }

    private function expectListPage(ListObjectsOutput $page): void
    {
        $matches = static fn (ListObjectsInput $input): bool => $input->getBucket() === 'test'
            && $input->getPrefix() === 'dir/'
            && $input->getMaxKeys() === 1
            && $input->getDelimiter() === '/'
            && $input->getMarker() === '';

        $this->client->shouldReceive('listObjects')
            ->once()
            ->withArgs([\Mockery::on($matches)])
            ->andReturn($page);
    }
}
